#!/bin/bash
# scripts/lib/store-outage.sh - The hubs' shared store fails under a transfer, and what came of it
#
# REDIS_FAULT_AT_SECONDS after the sender starts, REDIS_FAULT falls on the run's Redis:
#   outage  the proxy in front of it (REDIS_PROXY_PORT) is disabled for REDIS_OUTAGE_SECONDS: the hubs lose their
#           connections and are refused new ones, and the store keeps its data. Expiries run on meanwhile.
#   flush   FLUSHALL, then the connections the clients hold through the hub proxy (ENABLE_CHAOS) are closed
# The outcome is recorded, and judged with REDIS_FAULT_EXPECT=completed: the transfer completes, every item once
# and in order, no hub ends it, and the proxy takes no hub out of rotation. Otherwise the run fails only as a setup
# error: the fault did not fall mid-transfer, no hub met it, or, with REDIS_FAULT_ON_PARKED_TRANSFER=true, the hub
# was still reading the transfer.
#
# Written to $OUTPUT_DIR:
#   store-outage-events.log    each moment of the fault, with the lines received and whether the sender was alive
#   store-outage-progress.log  the sampler of lib/instance-loss.sh, from the start of the sender on
#   store-outage-health.log    per hub: when /health/ready was asked, the status, the duration and the body
#   store-outage-control.log   per hub: the same of a control request that reads the store
#   store-outage-keys.log      the seconds left to every key of the store, before, during and after the fault
#   store-outage-hub.log       what the hubs logged about the transfer from the fault on
#   store-outage-clients.log   what the sender and the receivers logged as warnings or worse from the fault on
#   store-outage.log           the record
#   store-outage.csv           the same on one row
#   store-outage-items.log     what the check of the receivers' CSVs against the source said
#
# Needs lib/instance-loss.sh, lib/redis.sh and lib/chaos.sh.

STORE_EVENTS="store-outage-events.log"
STORE_PROGRESS="store-outage-progress.log"
STORE_HEALTH="store-outage-health.log"
STORE_CONTROL="store-outage-control.log"
STORE_KEYS="store-outage-keys.log"
STORE_SAMPLER_PIDS=()
STORE_FAULT_PID=""

# A client id no run registers: the request reads a registration, finds none and changes nothing.
STORE_PROBE_CLIENT="00000000-0000-0000-0000-00000000feed"

epoch_now() { perl -MTime::HiRes=time -e 'printf "%.3f", time'; }

# The epoch $1 as the date and time the hubs' logs open a line with.
local_stamp() {
    perl -MPOSIX=strftime -e 'printf "%s.%03d\n", strftime("%Y-%m-%d %H:%M:%S", localtime($ARGV[0])), ($ARGV[0] - int($ARGV[0])) * 1000' "$1"
}

# "<asked at> <hub> <status> <seconds> <body>" for one hub's readiness endpoint, a second after each answer.
sample_health() {
    local hub=$1 port=$2 asked body code took
    set +e
    while :; do
        asked=$(epoch_now)
        IFS='|' read -r body code took <<< "$(curl -s --max-time 30 -w '|%{http_code}|%{time_total}' "http://localhost:$port/health/ready")"
        echo "$asked $hub $code $took $body"
        sleep 1
    done
}

# "<asked at> <hub> <status> <seconds>" for GET receivers of an unregistered client, the control request that
# reads the store and nothing else. A token, where the run has one, gets it past authentication.
sample_control() {
    local hub=$1 port=$2 asked
    local auth=()
    set +e
    [ -n "$SENDER_TOKEN" ] && auth=(-H "Authorization: Bearer $SENDER_TOKEN")
    while :; do
        asked=$(epoch_now)
        echo "$asked $hub $(curl -s -o /dev/null --max-time 30 -w '%{http_code} %{time_total}' "${auth[@]}" \
            "http://localhost:$port/api/client/$STORE_PROBE_CLIENT/receivers")"
        sleep 2
    done
}

# Every key of the store with the seconds it has left, read in one script so that they are of one instant.
record_store_keys() {
    {
        echo "== $1 at=$(epoch_now)"
        own_redis_cli EVAL "local out = {} for _, k in ipairs(redis.call('keys', 'transportr:*')) do table.insert(out, k .. ' ' .. redis.call('ttl', k)) end table.sort(out) return out" 0
    } >> "$OUTPUT_DIR/$STORE_KEYS" 2>&1
}

received_lines() {
    cat "$OUTPUT_DIR"/orders_*.csv 2>/dev/null | wc -l | tr -d ' '
}

sender_is_alive() {
    if ps -p "$SENDER_PID" > /dev/null 2>&1; then echo yes; else echo no; fi
}

# The injector: runs in the background, needs SENDER_PID and HUB_NAMES, and writes each moment to the events.
run_store_fault() {
    local events="$OUTPUT_DIR/$STORE_EVENTS"
    local transfer session sender_id receiver_id alive lines proxy_line t0 i
    set +e
    sleep "$REDIS_FAULT_AT_SECONDS"

    transfer=$(sed -nE 's/.*BRIDGE: Piping ([0-9a-f-]+):Data.*/\1/p' "$OUTPUT_DIR"/hub_*/hub*.log 2>/dev/null | head -1)
    if [ -z "$transfer" ]; then echo "no-bridge at=$(epoch_now)" >> "$events"; return 1; fi
    # Also what proves that this Redis is the one the hubs use.
    session=$(own_redis_cli GET "transportr:sessions:$transfer")
    sender_id=$(echo "$session" | sed -nE 's/.*"SenderId":"([0-9a-f-]+)".*/\1/p')
    receiver_id=$(echo "$session" | sed -nE 's/.*"ReceiverId":"([0-9a-f-]+)".*/\1/p')
    if [ -z "$sender_id" ] || [ -z "$receiver_id" ]; then
        echo "no-session transfer=$transfer at=$(epoch_now)" >> "$events"
        return 1
    fi

    record_store_keys "before"
    alive=$(sender_is_alive)
    lines=$(received_lines)
    # The proxy's log dates nothing: where it stands is what tells the fault's part of it from the rest.
    proxy_line=$(wc -l < "$OUTPUT_DIR/proxy.log" | tr -d ' ')
    t0=$(epoch_now)

    case "$REDIS_FAULT" in
        outage)
            set_proxy_enabled redis_proxy false || { echo "fault_failed at=$t0" >> "$events"; return 1; }
            echo "fault t0=$t0 transfer=$transfer sender=$sender_id receiver=$receiver_id sender_alive=$alive lines=$lines proxy_line=$proxy_line" >> "$events"
            sleep "$REDIS_OUTAGE_SECONDS"
            record_store_keys "end of the outage"
            set_proxy_enabled redis_proxy true || { echo "restore_failed at=$(epoch_now)" >> "$events"; return 1; }
            echo "restored t1=$(epoch_now) sender_alive=$(sender_is_alive) lines=$(received_lines)" >> "$events"
            ;;
        flush)
            own_redis_cli FLUSHALL >> "$events" || { echo "fault_failed at=$t0" >> "$events"; return 1; }
            set_proxy_enabled hub_proxy false && set_proxy_enabled hub_proxy true \
                || { echo "cut_failed at=$(epoch_now)" >> "$events"; return 1; }
            echo "fault t0=$t0 transfer=$transfer sender=$sender_id receiver=$receiver_id sender_alive=$alive lines=$lines proxy_line=$proxy_line" >> "$events"
            echo "cut t=$(epoch_now)" >> "$events"
            record_store_keys "right after the cut"
            # When each registration is back in the store, for 30 s.
            local back_sender="" back_receiver=""
            for ((i=0; i<150; i++)); do
                if [ -z "$back_sender" ] && [ "$(own_redis_cli EXISTS "transportr:clients:$sender_id")" == "1" ]; then
                    back_sender=$(epoch_now)
                    echo "registered_again side=sender t=$back_sender" >> "$events"
                fi
                if [ -z "$back_receiver" ] && [ "$(own_redis_cli EXISTS "transportr:clients:$receiver_id")" == "1" ]; then
                    back_receiver=$(epoch_now)
                    echo "registered_again side=receiver t=$back_receiver" >> "$events"
                fi
                [ -n "$back_sender" ] && [ -n "$back_receiver" ] && break
                sleep 0.2
            done
            ;;
    esac

    sleep 2
    record_store_keys "2 s after"
    sleep 18
    record_store_keys "20 s after"
}

# Run in the background once the sender has started; needs SENDER_PID, RECEIVER_PIDS, HUB_NAMES and HUB_PIDS.
start_store_fault() {
    local h pid
    : > "$OUTPUT_DIR/$STORE_EVENTS"
    : > "$OUTPUT_DIR/$STORE_KEYS"

    log_step "Scheduling a Redis $REDIS_FAULT, ${REDIS_FAULT_AT_SECONDS}s after the sender started..."

    perl -e "$INSTANCE_LOSS_SAMPLER" "$OUTPUT_DIR" "${HUB_PIDS[0]}" "${RECEIVER_PIDS[@]}" > "$OUTPUT_DIR/$STORE_PROGRESS" &
    STORE_SAMPLER_PIDS+=($!)
    : > "$OUTPUT_DIR/$STORE_HEALTH"
    : > "$OUTPUT_DIR/$STORE_CONTROL"
    for ((h=0; h<${#HUB_NAMES[@]}; h++)); do
        sample_health "${HUB_NAMES[$h]}" $((5001 + h)) >> "$OUTPUT_DIR/$STORE_HEALTH" &
        STORE_SAMPLER_PIDS+=($!)
        sample_control "${HUB_NAMES[$h]}" $((5001 + h)) >> "$OUTPUT_DIR/$STORE_CONTROL" &
        STORE_SAMPLER_PIDS+=($!)
    done
    for pid in "${STORE_SAMPLER_PIDS[@]}"; do register_pid "$pid"; done

    run_store_fault &
    STORE_FAULT_PID=$!
    register_pid $STORE_FAULT_PID
}

# The value of key $2 on the line of the events file, $1, that opens with $3.
event_field() {
    sed -nE "s/^$3 .*$2=([^ ]+).*/\1/p" "$1" | head -1
}

# "before: <answer> xN (at most Ss); during: ...; after: ..." for the samples of hub $2 in $1. $3 and $4 are when
# the fault started and ended; an answer is the status, with the body where the file has one.
phase_summary() {
    awk -v hub="$2" -v t0="$3" -v t1="$4" '
        $2 != hub { next }
        {
            phase = ($1 < t0) ? 1 : (($1 < t1) ? 2 : 3)
            answer = $3 (NF > 4 ? " " $5 : "")
            key = phase SUBSEP answer
            if (!(key in n)) { k[phase]++; answers[phase, k[phase]] = answer }
            n[key]++
            if ($4 + 0 > most[key]) most[key] = $4 + 0
        }
        END {
            split("before during after", names, " ")
            for (p = 1; p <= 3; p++) {
                if (!k[p]) continue
                printf "%s%s:", (shown++ ? "; " : ""), names[p]
                for (i = 1; i <= k[p]; i++) {
                    key = p SUBSEP answers[p, i]
                    printf "%s %s x%d (at most %.2fs)", (i > 1 ? "," : ""), answers[p, i], n[key], most[key]
                }
            }
        }' "$1"
}

# Seconds from $4 until hub $2 first gave, in under a second, the answer $3 to a request of $1 asked after $4.
first_normal() {
    awk -v hub="$2" -v want="$3" -v from="$4" '
        $2 == hub && $1 >= from && $4 < 1 && $3 (NF > 4 ? " " $5 : "") == want { printf "%.1fs", $1 + $4 - from; found = 1; exit }
        END { if (!found) printf "never" }' "$1"
}

# "<count> (first at <time>)": the write streams side $1 opened for transfer $2 from the stamp $3 on.
reopenings() {
    cat "$OUTPUT_DIR"/$1[0-9]*.log 2>/dev/null | grep "Write stream (.*) of Transfer=$2 opened over" \
        | awk -v from="$3" '($1 " " $2) >= from { print $2 }' | sort \
        | awk '{ if (!n++) first = $1 } END { if (n) printf "%d (first at %s)", n, first; else printf "none" }'
}

# When client $1 was next registered after the stamp $2, and the requests refused for lack of its registration
# from then on: a key may expire after the store came back, before its client is heard again.
registration_after() {
    local connected refused
    connected=$(cat "$OUTPUT_DIR"/hub_*/hub*.log 2>/dev/null | grep -E "Client \"?$1\"? connected with groups" \
        | awk -v from="$2" '($1 " " $2) >= from { print $2 }' | sort | head -1)
    refused=$(cat "$OUTPUT_DIR"/hub_*/hub*.log 2>/dev/null | grep -E "Request of \"?$1\"? refused: no registration" \
        | awk -v from="$2" '($1 " " $2) >= from { print $2 }' | sort \
        | awk '{ if (!n++) first = $1; last = $1 } END { if (n) printf "%d (%s to %s)", n, first, last; else printf "none" }')
    echo "${connected:+registered again at }${connected:-no new registration}; requests refused for lack of a registration: $refused"
}

# The failed renewals of transfer $1's session between the stamps $2 and $3. A hub renews on the bytes it reads,
# at most every 10 s, so during an outage these are when it was still reading.
failed_renewals() {
    cat "$OUTPUT_DIR"/hub_*/hub*.log 2>/dev/null | grep "Could not renew the session of $1" \
        | awk -v from="$2" -v to="$3" '($1 " " $2) >= from && ($1 " " $2) < to { print $2 }' | sort \
        | awk -F: '{
                at = $1 * 3600 + $2 * 60 + $3
                if (!n++) first = $0; else if (at - previous > widest) widest = at - previous
                previous = at; last = $0
            }
            END { if (n) printf "%d, from %s to %s, at most %.1fs apart", n, first, last, widest; else printf "none" }'
}

# "<count> <first>": the records of hub $1, from the stamp $2 on, that say the store failed it.
store_errors() {
    cat "$OUTPUT_DIR/hub_$1"/hub*.log 2>/dev/null | awk -v from="$2" '
        /^[0-9][0-9][0-9][0-9]-/ { at = $1 " " $2; counted = 0 }
        /Redis(Connection|Timeout|Server)Exception|Could not renew the session|state store probe failed/ && at >= from && !counted {
            counted = 1; n++
            if (n == 1) first = at
        }
        END { print n + 0, first }'
}

# The seconds from $2 to $1, or $3 when $1 never came.
since() {
    if [ -z "$1" ]; then echo "$3"; else awk -v a="$2" -v b="$1" 'BEGIN { printf "%.1fs", b - a }'; fi
}

# Waits for the sender, the receivers and the injector to end, up to TRANSFER_TIMEOUT_SECONDS after the sender
# started ($1, epoch seconds), then writes the record. Non-zero only when the run set no scene.
observe_store_fault() {
    local sender_started=$1
    local deadline=$(( sender_started + ${TRANSFER_TIMEOUT_SECONDS:?a store fault run needs TRANSFER_TIMEOUT_SECONDS} ))
    local events="$OUTPUT_DIR/$STORE_EVENTS"
    local report="$OUTPUT_DIR/store-outage.log"
    local pid now sender_ended="" receivers_ended=""

    log_step "Waiting for the clients and the fault to end (at most ${TRANSFER_TIMEOUT_SECONDS}s after the sender started)..."
    while :; do
        now=$(epoch_now)
        if [ -z "$sender_ended" ] && [ "$(sender_is_alive)" == "no" ]; then
            sender_ended=$now
        fi
        if [ -z "$receivers_ended" ]; then
            receivers_ended=$now
            for pid in "${RECEIVER_PIDS[@]}"; do
                if ps -p "$pid" > /dev/null 2>&1; then receivers_ended=""; break; fi
            done
        fi
        if [ -n "$sender_ended" ] && [ -n "$receivers_ended" ] && ! ps -p "$STORE_FAULT_PID" > /dev/null 2>&1; then
            break
        fi
        if [ "${now%.*}" -ge "$deadline" ]; then break; fi
        sleep 0.5
    done
    for pid in "${STORE_SAMPLER_PIDS[@]}" "$STORE_FAULT_PID"; do
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done

    local t0 t1 transfer sender_id receiver_id sender_alive lines_at_fault
    t0=$(event_field "$events" t0 fault)
    if [ -z "$t0" ]; then
        log_error "❌ Setup error: the fault did not happen ($(cat "$events" 2>/dev/null))"
        return 1
    fi
    transfer=$(event_field "$events" transfer fault)
    sender_id=$(event_field "$events" sender fault)
    receiver_id=$(event_field "$events" receiver fault)
    sender_alive=$(event_field "$events" sender_alive fault)
    lines_at_fault=$(event_field "$events" lines fault)

    local lasted="" t1_name="the fault"
    if [ "$REDIS_FAULT" == "outage" ]; then
        t1=$(event_field "$events" t1 restored)
        if [ -z "$t1" ]; then
            log_error "❌ Setup error: the store was not given back ($(cat "$events"))"
            return 1
        fi
        lasted=$(awk -v a="$t0" -v b="$t1" 'BEGIN { printf "%.1fs", b - a }')
        t1_name="the store came back"
    else
        t1=$t0
    fi

    local sender_outcome receiver_outcome lines
    sender_outcome=$(side_outcome "sender[0-9]*.log" "\[SENDER\]\[STATS\] Transfer .* complete:" "\[ERR\] Transfer .* failed")
    receiver_outcome=$(side_outcome "receiver[0-9]*.log" "\] Transfer completed\." "\] Critical error")
    lines=$(received_lines)

    local completed=0 stall stall_from interval
    [ "$receiver_outcome" == "completed" ] && completed=1
    read -r stall stall_from interval <<< "$(longest_stall "$OUTPUT_DIR/$STORE_PROGRESS" "$t0" "$completed")"
    local resumed
    resumed=$(awk -v t1="$t1" '$1 < t1 { size = $2; next } $2 != size { printf "%.1fs", $1 - t1; found = 1; exit }
        END { if (!found) printf "no line after it" }' "$OUTPUT_DIR/$STORE_PROGRESS")

    # A line count alone lets a duplicate make up for a missing item. A truncated file passes the order
    # check, so the two are said apart.
    local items="no" order="no" f
    source "$SCRIPT_DIR/lib/items.sh"
    check_item_output > "$OUTPUT_DIR/store-outage-items.log" 2>&1 && items="yes"
    order="yes"
    for f in "$OUTPUT_DIR"/orders_*.csv; do
        check_item_order "$f" >> "$OUTPUT_DIR/store-outage-items.log" 2>&1 || order="no"
    done

    local from h
    from=$(local_stamp "$t0")
    for h in "${HUB_NAMES[@]}"; do
        grep -h "$transfer" "$OUTPUT_DIR/hub_$h"/hub*.log 2>/dev/null | sed "s/^/$h /"
    done | awk -v from="$from" '($2 " " $3) >= from' | sort -k2,3 > "$OUTPUT_DIR/store-outage-hub.log"
    local end_line refusal_line
    end_line=$(grep -E "INACTIVE|STALLED|ended \(|finished cleanly|no longer holds" "$OUTPUT_DIR/store-outage-hub.log" | head -1 | cut -c1-260)
    refusal_line=$(echo "$end_line" | awk 'NF { print $2 " " $3 }')
    refusal_line=$(grep -E "refused|denied|does not know" "$OUTPUT_DIR/store-outage-hub.log" \
        | awk -v until="$refusal_line" 'until == "" || ($2 " " $3) < until' | head -1 | cut -c1-260)

    local side
    : > "$OUTPUT_DIR/store-outage-clients.log"
    for side in sender receiver; do
        cat "$OUTPUT_DIR"/$side[0-9]*.log 2>/dev/null | grep -E "\[(WRN|ERR|FTL)\]" \
            | awk -v from="$from" -v side="$side" '($1 " " $2) >= from { print side, $0 }' >> "$OUTPUT_DIR/store-outage-clients.log"
    done

    # What the hubs logged of the store: errors while it was out, or, once emptied, what they found missing
    # about this run's clients.
    local errors="" errors_total=0 count first met=""
    for h in "${HUB_NAMES[@]}"; do
        read -r count first <<< "$(store_errors "$h" "$from")"
        errors="${errors:+$errors, }hub $h: $count${first:+ (first at ${first#* })}"
        errors_total=$(( errors_total + count ))
    done
    if [ "$REDIS_FAULT" == "flush" ]; then
        met=$(cat "$OUTPUT_DIR"/hub_*/hub*.log 2>/dev/null \
            | grep -E "($sender_id|$receiver_id).*(holds no registration|refused|connected with groups)|$transfer.*(refused|denied|does not know)|denied.*$transfer" \
            | awk -v from="$from" '($1 " " $2) >= from' | sort | head -8 | cut -c1-220)
    fi

    # The keys present before the fault and gone by the end of the outage: nothing but an expiry removes one then.
    local expired="" gone=""
    if [ "$REDIS_FAULT" == "outage" ]; then
        gone=$(awk -v sender="transportr:clients:$sender_id" -v receiver="transportr:clients:$receiver_id" '
            /^== / { phase = $2; next } phase == "20" { seen[$1] = 1; after = 1 }
            END { if (!after) exit
                  if (!(sender in seen)) printf "sender "
                  if (!(receiver in seen)) printf "receiver" }' "$OUTPUT_DIR/$STORE_KEYS")
        expired=$(awk '/^== / { phase = $2; next } phase == "before" { left[$1] = $2 }
            phase == "end" { delete left[$1] }
            END { for (k in left) printf "%s (%ss left before) ", k, left[k] }' "$OUTPUT_DIR/$STORE_KEYS")
    fi

    # What the load balancer made of the hubs, and the requests it could not send where their cookie said.
    local after health_changes strayed
    after=$(tail -n +"$(( $(event_field "$events" proxy_line fault) + 1 ))" "$OUTPUT_DIR/proxy.log" 2>/dev/null)
    health_changes=$(echo "$after" | sed -nE "s/.*Active health state of destination .(hub-[a-z]). .* is set to .([A-Za-z]+).*/\1 \2/p" | tr '\n' ',' | sed 's/,$//; s/,/, /g')
    strayed=$(echo "$after" | grep -c "Destination matching to the request affinity key is not found" || true)

    # Renewed on the bytes a hub reads, so none that failed during the outage says it was reading nothing.
    local renewals=""
    [ -n "$lasted" ] && renewals=$(failed_renewals "$transfer" "$from" "$(local_stamp "$t1")")

    local sender_hub receiver_hub bridges sender_openings receiver_openings
    sender_hub=$(hubs_logging "connected with groups \[senders")
    receiver_hub=$(hubs_logging "connected with groups \[receivers")
    bridges=$(hubs_logging "BRIDGE: Piping $transfer:Data")
    sender_openings=$(write_openings sender "$transfer" | tally)
    receiver_openings=$(write_openings receiver "$transfer" | tally)

    {
        echo "hubs: ${#HUB_NAMES[@]}, registered: sender on ${sender_hub% }, receiver on ${receiver_hub% }"
        echo "fault: $REDIS_FAULT at $(local_stamp "$t0"), ${REDIS_FAULT_AT_SECONDS}s after the sender started${lasted:+, lasted $lasted}; sender alive: $sender_alive, lines received then: $lines_at_fault"
        [ -n "$lasted" ] && echo "store back: $(local_stamp "$t1"), lines received then: $(event_field "$events" lines restored), sender alive: $(event_field "$events" sender_alive restored)"
        echo "transfer: $transfer"
        echo "write streams opened: sender ${sender_openings:-none}; receiver ${receiver_openings:-none}"
        echo "write streams reopened from the fault on: sender $(reopenings sender "$transfer" "$from"); receiver $(reopenings receiver "$transfer" "$from")"
        echo "sender: $sender_outcome, ended $(since "$sender_ended" "$t0" "still running") after the fault${lasted:+, $(since "$sender_ended" "$t1" "still running") after $t1_name}"
        echo "receiver: $receiver_outcome, ended $(since "$receivers_ended" "$t0" "still running") after the fault${lasted:+, $(since "$receivers_ended" "$t1" "still running") after $t1_name}"
        echo "lines received: $lines of ${NUM_ITEMS:-2000000}; every item once and in order: $items; no gap or duplicate in what arrived: $order"
        echo "receivers, longest time without progress after the fault: ${stall}s, from ${stall_from}s after it (samples at most ${interval}s apart)"
        echo "receivers, first line after $t1_name: $resumed"
        echo "hubs that piped the data bridge, before or after: ${bridges:-none}"
        echo "proxy, changes of the hubs' health from the fault on: ${health_changes:-none}; requests whose affinity hub was not available: $strayed"
        echo "store errors logged from the fault on: $errors"
        [ -n "$lasted" ] && echo "session renewals that failed during the outage (the hub was reading the transfer): $renewals"
        echo "first end of the transfer a hub logged: ${end_line:-none}"
        echo "first request about it a hub refused before that: ${refusal_line:-none}"
        for side in sender receiver; do
            echo "$side, warnings and errors from the fault on (ids and figures folded, count, first at):"
            awk -v side="$side" '$1 == side {
                    at = $3; line = $0; sub(/^[^]]*\] /, "", line)
                    gsub(/[0-9a-f]{8}-[0-9a-f-]+/, "<id>", line); gsub(/[0-9]+/, "N", line)
                    line = substr(line, 1, 170)
                    if (!(line in n)) { order[++k] = line; first[line] = at }
                    n[line]++
                }
                END { if (!k) print "    none"
                      for (i = 1; i <= k && i <= 8; i++) printf "    %s x%d (%s)\n", order[i], n[order[i]], first[order[i]] }' \
                "$OUTPUT_DIR/store-outage-clients.log"
        done
        for h in "${HUB_NAMES[@]}"; do
            echo "hub $h /health/ready: $(phase_summary "$OUTPUT_DIR/$STORE_HEALTH" "$h" "$t0" "$t1")"
            echo "hub $h control request (GET receivers of an unregistered client): $(phase_summary "$OUTPUT_DIR/$STORE_CONTROL" "$h" "$t0" "$t1")"
            if [ -n "$lasted" ]; then
                echo "hub $h back to normal (Healthy, and the control request's 404, each in under 1s) after the store came back: health $(first_normal "$OUTPUT_DIR/$STORE_HEALTH" "$h" "200 Healthy" "$t1"), control $(first_normal "$OUTPUT_DIR/$STORE_CONTROL" "$h" "404" "$t1")"
            fi
        done
        if [ "$REDIS_FAULT" == "outage" ]; then
            echo "keys expired during the outage: ${expired:-none}"
            echo "client registrations gone 20s after it: ${gone:-none}"
            echo "sender after the store came back: $(registration_after "$sender_id" "$(local_stamp "$t1")")"
            echo "receiver after the store came back: $(registration_after "$receiver_id" "$(local_stamp "$t1")")"
        else
            echo "registration back in the store: sender $(since "$(sed -nE 's/^registered_again side=sender t=//p' "$events")" "$t0" "not within 30s"), receiver $(since "$(sed -nE 's/^registered_again side=receiver t=//p' "$events")" "$t0" "not within 30s") after the fault"
            echo "what the hubs logged of the clients and the transfer in the emptied store (first 8):"
            echo "${met:-none}" | sed 's/^/    /'
        fi
    } | tee "$report"

    {
        echo "fault,at,lasted,sender,sender_delay,receiver,receiver_delay,lines,items_in_order,longest_stall,store_errors,lines_at_fault"
        echo "$REDIS_FAULT,${REDIS_FAULT_AT_SECONDS}s,${lasted:-n/a},\"$sender_outcome\",$(since "$sender_ended" "$t0" "still running"),\"$receiver_outcome\",$(since "$receivers_ended" "$t0" "still running"),$lines,$items,${stall}s,$errors_total,$lines_at_fault"
    } > "$OUTPUT_DIR/store-outage.csv"

    if [ "$sender_alive" != "yes" ] || [ "$lines_at_fault" -eq 0 ] || [ "$lines_at_fault" -ge "${NUM_ITEMS:-2000000}" ]; then
        log_error "❌ Setup error: the fault did not fall mid-transfer (sender alive: $sender_alive, $lines_at_fault lines received)"
        return 1
    fi
    if [ "$REDIS_FAULT" == "outage" ] && [ "$errors_total" -eq 0 ]; then
        log_error "❌ Setup error: no hub logged a failure of the store; are the hubs behind the proxy (USE_REDIS)?"
        return 1
    fi
    if [ "$REDIS_FAULT" == "flush" ] && [ -z "$met" ]; then
        log_error "❌ Setup error: no hub logged anything of the clients or the transfer after the flush"
        return 1
    fi
    if [ "$REDIS_FAULT_ON_PARKED_TRANSFER" == "true" ] && [ "$renewals" != "none" ]; then
        log_error "❌ Setup error: the pipe was not full, the hub was reading the transfer during the outage ($renewals)"
        return 1
    fi

    if [ "$REDIS_FAULT_EXPECT" == "completed" ]; then
        local failed=0 ended
        if [ "$sender_outcome" != "completed" ] || [ "$receiver_outcome" != "completed" ] || [ "$items" != "yes" ]; then
            log_error "❌ The transfer did not complete across the fault: sender $sender_outcome, receiver $receiver_outcome, $lines lines, every item once and in order: $items"
            failed=1
        fi
        # A transfer a hub ends can still complete, when its streams reopen on a session that was not deleted.
        ended=$(grep -E "INACTIVE|STALLED|ended \(|ended at the request" "$OUTPUT_DIR/store-outage-hub.log" | head -1 | cut -c1-260)
        if [ -n "$ended" ]; then
            log_error "❌ A hub ended the transfer: $ended"
            failed=1
        fi
        if echo "$health_changes" | grep -q "Unhealthy"; then
            log_error "❌ The proxy took a hub out of rotation, for a store that both hubs share: $health_changes"
            failed=1
        fi
        [ "$failed" -eq 0 ] || return 1
        log_info "✅ The transfer completed across the fault"
    fi
}

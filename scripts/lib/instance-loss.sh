#!/bin/bash
# scripts/lib/instance-loss.sh - The hub that holds a transfer's bridge goes away, and what came of it
#
# HA_KILL_BRIDGE_HUB_AT_SECONDS after the sender starts, the hub whose log says it pipes the transfer's
# data bridge is sent HA_KILL_SIGNAL: KILL (the default), a crash, or TERM, a planned stop, which runs
# the host's shutdown and the hub's drain. The run then waits for the clients and that hub to end, up
# to TRANSFER_TIMEOUT_SECONDS after the sender started, and records what came of the transfer: what
# a lost instance does to a transfer in flight depends on the load balancer in front. The run judges
# the outcome only when the scenario names the one it expects (HA_INSTANCE_LOSS_EXPECT=completed), and
# then, when it sets them, how long the receivers made no progress (HA_MAX_STALL_SECONDS) and how long
# the signalled hub lived on (HA_MAX_HUB_LIFETIME_SECONDS): a transfer can complete with both far off.
# Otherwise it fails only when the signal did not fall mid-transfer, or, with ASSERT_WRITE_TRANSPORT,
# when a side did not first open its write stream over it: what a client reopens its stream over
# afterwards is part of the record.
#
# Written to $OUTPUT_DIR:
#   instance-loss-events.log   the signal: which hub, its transfer, the sender alive or not, the lines
#                              received by then, where the proxy's log stood
#   instance-loss-samples.log  from the signal on: the time, the bytes of the receivers' CSVs, whether
#                              the signalled hub is alive, how many receivers are
#   instance-loss.log          the outcome of each side, its delay after the signal, the lines
#                              received, how long the hub lived on, the longest time the receivers made
#                              no progress, and the requests of the transfer the proxy forwarded after
#                              the signal
#   instance-loss.csv          the same outcome on one row, for a table over several runs
#   instance-loss-items.log    what the check of the receivers' CSVs against the source said

INSTANCE_LOSS_EVENTS="instance-loss-events.log"
INSTANCE_LOSS_SAMPLES="instance-loss-samples.log"
LOSS_WATCH_PID=""

# perl, because date(1) stops at the second on macOS. A zombie counts as ended: the shell may not have
# reaped the hub yet.
INSTANCE_LOSS_SAMPLER='
use Time::HiRes qw(time sleep);
$| = 1;
my ($dir, $hub, @receivers) = @ARGV;
sub alive { return `ps -o state= -p $_[0]` =~ /^\s*[^Z\s]/ ? 1 : 0 }
while (1) {
    my $bytes = 0;
    $bytes += (-s $_) || 0 for glob("$dir/orders_*.csv");
    my $left = grep { alive($_) } @receivers;
    printf "%.3f %d %d %d\n", time, $bytes, alive($hub), $left;
    sleep 0.2;
}'

# Run in the background once the sender has started; needs SENDER_PID, RECEIVER_PIDS, HUB_NAMES and
# HUB_PIDS. Once the signal is sent, the same process samples the run until it is killed.
start_bridge_hub_kill() {
    local at=$1
    local signal=${HA_KILL_SIGNAL:-KILL}
    local events="$OUTPUT_DIR/$INSTANCE_LOSS_EVENTS"
    local samples="$OUTPUT_DIR/$INSTANCE_LOSS_SAMPLES"
    : > "$events"
    : > "$samples"
    (
        sleep "$at"
        local h hub="" pid="" transfer="" sender_alive=no proxy_line lines t0
        for ((h=0; h<${#HUB_NAMES[@]}; h++)); do
            transfer=$(sed -nE 's/.*BRIDGE: Piping ([0-9a-f-]+):Data.*/\1/p' "$OUTPUT_DIR/hub_${HUB_NAMES[$h]}"/hub*.log 2>/dev/null | head -1)
            if [ -n "$transfer" ]; then
                hub=${HUB_NAMES[$h]}
                pid=${HUB_PIDS[$h]}
                break
            fi
        done
        if [ -z "$hub" ]; then
            echo "no-bridge at=$(date +%s)" >> "$events"
            exit 0
        fi
        lines=$(cat "$OUTPUT_DIR"/orders_*.csv 2>/dev/null | wc -l | tr -d ' ')
        ps -p "$SENDER_PID" > /dev/null 2>&1 && sender_alive=yes
        proxy_line=$(wc -l < "$OUTPUT_DIR/proxy.log" | tr -d ' ')
        t0=$(perl -MTime::HiRes=time -e 'printf "%.3f", time')
        kill -s "$signal" "$pid" 2>/dev/null
        echo "signalled hub=$hub pid=$pid transfer=$transfer signal=$signal at=$(date +%s) t0=$t0 sender_alive=$sender_alive lines=$lines proxy_line=$proxy_line" >> "$events"
        exec perl -e "$INSTANCE_LOSS_SAMPLER" "$OUTPUT_DIR" "$pid" "${RECEIVER_PIDS[@]}" >> "$samples"
    ) &
    LOSS_WATCH_PID=$!
    register_pid $LOSS_WATCH_PID
}

# The value of key $2 on the signal line of the events file, $1.
signal_field() {
    sed -nE "s/^signalled .*$2=([^ ]+).*/\1/p" "$1" | head -1
}

# The hubs whose structured log holds the grep pattern $1, as "a b". A hub's console log has none of
# the library's lines.
hubs_logging() {
    grep -l "$1" "$OUTPUT_DIR"/hub_*/hub*.log 2>/dev/null | sed -E 's#.*/hub_([a-z]+)/[^/]*$#\1#' | sort -u | tr '\n' ' '
}

# The transports side $1 (sender or receiver) opened its write stream of transfer $2 over, in order.
write_openings() {
    grep -h "Write stream (.*) of Transfer=$2 opened over" "$OUTPUT_DIR"/$1[0-9]*.log 2>/dev/null \
        | tr -d '"' | sed -E 's/.*opened over //'
}

# "a x3, b x1" for the lines read, in order of first appearance.
tally() {
    awk 'NF { if (!($0 in n)) order[++k] = $0; n[$0]++ }
        END { for (i = 1; i <= k; i++) printf "%s%s x%d", (i > 1 ? ", " : ""), order[i], n[order[i]] }'
}

# Whether the duration $1, as "7.6s", is at most $2 seconds. "still alive after 7.6s" is within no bound.
within() {
    case "$1" in *" "*) return 1 ;; esac
    awk -v duration="${1%s}" -v bound="$2" 'BEGIN { exit !(duration + 0 <= bound + 0) }'
}

# "<seconds> <from> <interval>": from the time $2 to the last receiver's exit, or to the end of the samples of
# $1, the longest time the receivers' CSVs did not grow, how long after $2 it began, and the widest gap
# between two samples. The silence after the last line counts unless the transfer completed ($3 is 1).
longest_stall() {
    awk -v t0="$2" -v completed="$3" '
        $1 < t0 { next }
        !seen { seen = 1; mark = t0; size = $2; previous = $1 }
        { if ($1 - previous > interval) interval = $1 - previous; previous = $1 }
        $2 != size { if ($1 - mark > longest) { longest = $1 - mark; from = mark - t0 } mark = $1; size = $2 }
        { end = $1 }
        $4 == 0 { exit }
        END {
            if (!completed && end - mark > longest) { longest = end - mark; from = mark - t0 }
            printf "%.1f %.1f %.2f", longest, from, interval
        }' "$1"
}

# What one side's structured log says of the transfer: "completed", "failed: <exception>", or "none".
# $1 is the glob of its logs in $OUTPUT_DIR, $2 the line of a success, $3 the line of a failure, which
# the exception follows.
side_outcome() {
    local glob=$1 completed=$2 failed=$3 exception
    if grep -qh "$completed" "$OUTPUT_DIR"/$glob 2>/dev/null; then
        echo "completed"
    elif grep -qh "$failed" "$OUTPUT_DIR"/$glob 2>/dev/null; then
        exception=$(grep -h -A1 "$failed" "$OUTPUT_DIR"/$glob 2>/dev/null | grep -v "$failed" | grep -v '^--$' | head -1)
        echo "failed: ${exception:-no exception logged}"
    else
        echo "none"
    fi
}

# Waits for the sender, the receivers and the signalled hub to end, up to TRANSFER_TIMEOUT_SECONDS
# after the sender started ($1, epoch seconds), then writes the record. Non-zero when the run set no
# scene, or when the outcome is not the one HA_INSTANCE_LOSS_EXPECT names.
observe_instance_loss() {
    local sender_started=$1
    local deadline=$(( sender_started + ${TRANSFER_TIMEOUT_SECONDS:?an instance loss run needs TRANSFER_TIMEOUT_SECONDS} ))
    local events="$OUTPUT_DIR/$INSTANCE_LOSS_EVENTS"
    local samples="$OUTPUT_DIR/$INSTANCE_LOSS_SAMPLES"
    local report="$OUTPUT_DIR/instance-loss.log"
    local pid sender_ended="" receivers_ended="" now hub_alive

    log_step "Waiting for the clients and the signalled hub to end (at most ${TRANSFER_TIMEOUT_SECONDS}s after the sender started)..."
    while :; do
        now=$(date +%s)
        if [ -z "$sender_ended" ] && ! ps -p "$SENDER_PID" > /dev/null 2>&1; then
            sender_ended=$now
        fi
        if [ -z "$receivers_ended" ]; then
            receivers_ended=$now
            for pid in "${RECEIVER_PIDS[@]}"; do
                if ps -p "$pid" > /dev/null 2>&1; then receivers_ended=""; break; fi
            done
        fi
        # A hub that was stopped may outlive the clients, while its shutdown waits.
        hub_alive=$(tail -n 1 "$samples" 2>/dev/null | cut -d' ' -f3)
        if [ -n "$sender_ended" ] && [ -n "$receivers_ended" ]; then
            if ! grep -q "^signalled " "$events" 2>/dev/null || [ "$hub_alive" == "0" ]; then break; fi
        fi
        if [ "$now" -ge "$deadline" ]; then break; fi
        sleep 1
    done
    kill "$LOSS_WATCH_PID" 2>/dev/null || true
    wait "$LOSS_WATCH_PID" 2>/dev/null || true

    if ! grep -q "^signalled " "$events" 2>/dev/null; then
        log_error "❌ Setup error: no hub was signalled ($(cat "$events" 2>/dev/null)); is a bridge piped by then?"
        return 1
    fi

    local signalled_at t0 signal hub transfer proxy_line sender_alive lines_at_signal
    signalled_at=$(signal_field "$events" at)
    t0=$(signal_field "$events" t0)
    signal=$(signal_field "$events" signal)
    hub=$(signal_field "$events" hub)
    transfer=$(signal_field "$events" transfer)
    proxy_line=$(signal_field "$events" proxy_line)
    sender_alive=$(signal_field "$events" sender_alive)
    lines_at_signal=$(signal_field "$events" lines)

    local sender_outcome receiver_outcome lines=0 f
    sender_outcome=$(side_outcome "sender[0-9]*.log" "\[SENDER\]\[STATS\] Transfer .* complete:" "\[ERR\] Transfer .* failed")
    receiver_outcome=$(side_outcome "receiver[0-9]*.log" "\] Transfer completed\." "\] Critical error")
    for f in "$OUTPUT_DIR"/orders_*.csv; do
        [ -e "$f" ] && lines=$(( lines + $(wc -l < "$f" | tr -d ' ') ))
    done

    local sender_delay="still running" receiver_delay="still running"
    [ -n "$sender_ended" ] && sender_delay="$(( sender_ended - signalled_at ))s"
    [ -n "$receivers_ended" ] && receiver_delay="$(( receivers_ended - signalled_at ))s"

    local hub_lifetime
    hub_lifetime=$(awk -v t0="$t0" '
        $3 == 0 { printf "%.1fs", $1 - t0; ended = 1; exit }
        { last = $1 }
        END { if (!ended) printf "still alive after %.1fs", last - t0 }' "$samples")

    local completed=0 stall stall_from interval
    [ "$receiver_outcome" == "completed" ] && completed=1
    read -r stall stall_from interval <<< "$(longest_stall "$samples" "$t0" "$completed")"

    # A line count alone lets a duplicate make up for a missing item. Recorded here, and judged only
    # with HA_INSTANCE_LOSS_EXPECT.
    local items="no (instance-loss-items.log)"
    source "$SCRIPT_DIR/lib/items.sh"
    check_item_output > "$OUTPUT_DIR/instance-loss-items.log" 2>&1 && items="yes"

    # Every request of the transfer the proxy forwarded after the signal: the data plane's streams,
    # each segment being a request of its own, and the control plane's probe and heartbeat.
    local after requests refused bridges
    after=$(tail -n +"$(( proxy_line + 1 ))" "$OUTPUT_DIR/proxy.log" 2>/dev/null)
    requests=$(echo "$after" \
        | sed -nE "s#.*Proxying to http://localhost:([0-9]+)/api/(stream/$transfer/(send|receive|abort)|client/[0-9a-f-]+/transfers/$transfer/(ping|heartbeat)).*#\3\4@\1#p" \
        | tally)
    refused=$(echo "$after" | grep -c "Connection refused" || true)
    bridges=$(hubs_logging "BRIDGE: Piping $transfer:Data")

    local sender_hub receiver_hub sender_openings receiver_openings health_path=""
    sender_hub=$(hubs_logging "connected with groups \[senders")
    receiver_hub=$(hubs_logging "connected with groups \[receivers")
    sender_hub=${sender_hub% }
    receiver_hub=${receiver_hub% }
    bridges=${bridges% }
    sender_openings=$(write_openings sender "$transfer" | tally)
    receiver_openings=$(write_openings receiver "$transfer" | tally)
    [ "$PROXY_HEALTH_CHECK" == "active" ] && health_path=${PROXY_HEALTH_PATH:-/health}

    {
        echo "health check: ${PROXY_HEALTH_CHECK:-none}${health_path:+ on $health_path}, hubs: ${#HUB_NAMES[@]}"
        echo "registered: sender on ${sender_hub:-none}, receiver on ${receiver_hub:-none} (two hubs: it registered again after the signal)"
        echo "signalled: hub $hub with SIG$signal (transfer $transfer), $(( signalled_at - sender_started ))s after the sender started, sender alive: $sender_alive, lines received by then: $lines_at_signal"
        echo "write streams opened: sender ${sender_openings:-none}; receiver ${receiver_openings:-none}"
        echo "sender: $sender_outcome, ended: $sender_delay after the signal"
        echo "receiver: $receiver_outcome, ended: $receiver_delay after the signal"
        echo "lines received: $lines of ${NUM_ITEMS:-2000000}"
        echo "every item of the source, once and in order: $items"
        echo "signalled hub, lifetime after the signal: $hub_lifetime"
        echo "receivers, longest time without progress after the signal: ${stall}s, from ${stall_from}s after it (size of their CSVs, samples at most ${interval}s apart)"
        echo "hubs that piped the data bridge, before or after: ${bridges:-none}"
        echo "requests of the transfer after the signal (route@hub port, in order of first appearance): ${requests:-none}"
        echo "proxy errors 'Connection refused' after the signal: $refused"
    } | tee "$report"

    {
        echo "health_check,hubs,sender_hubs,receiver_hubs,signalled_hub,sender,sender_delay,receiver,receiver_delay,lines,bridge_hubs,refused,signal,health_path,lines_at_signal,hub_lifetime,longest_stall,items_in_order"
        echo "${PROXY_HEALTH_CHECK:-none},${#HUB_NAMES[@]},$sender_hub,$receiver_hub,$hub,\"$sender_outcome\",$sender_delay,\"$receiver_outcome\",$receiver_delay,$lines,$bridges,$refused,$signal,$health_path,$lines_at_signal,\"$hub_lifetime\",${stall}s,${items%% *}"
    } > "$OUTPUT_DIR/instance-loss.csv"

    if [ "$sender_alive" != "yes" ] || [ "$lines_at_signal" -eq 0 ] || [ "$lines_at_signal" -ge "${NUM_ITEMS:-2000000}" ]; then
        log_error "❌ Setup error: the signal did not fall mid-transfer (sender alive: $sender_alive, $lines_at_signal lines received)"
        return 1
    fi

    if [ -n "$ASSERT_WRITE_TRANSPORT" ]; then
        local side
        for side in sender receiver; do
            if [ "$(write_openings "$side" "$transfer" | head -n 1)" != "$ASSERT_WRITE_TRANSPORT" ]; then
                log_error "❌ Setup error: the $side did not first open its write stream over $ASSERT_WRITE_TRANSPORT"
                return 1
            fi
        done
    fi

    if [ "$HA_INSTANCE_LOSS_EXPECT" = "completed" ]; then
        if [ "$sender_outcome" != "completed" ] || [ "$receiver_outcome" != "completed" ] || [ "$lines" -ne "${NUM_ITEMS:-2000000}" ]; then
            log_error "❌ The transfer did not complete across the loss of hub $hub: sender $sender_outcome, receiver $receiver_outcome, $lines lines"
            return 1
        fi
        check_item_output || return 1
        local late=0
        if [ -n "$HA_MAX_STALL_SECONDS" ] && ! within "${stall}s" "$HA_MAX_STALL_SECONDS"; then
            log_error "❌ The receivers made no progress for ${stall}s after the signal, more than the ${HA_MAX_STALL_SECONDS}s allowed"
            late=1
        fi
        if [ -n "$HA_MAX_HUB_LIFETIME_SECONDS" ] && ! within "$hub_lifetime" "$HA_MAX_HUB_LIFETIME_SECONDS"; then
            log_error "❌ Hub $hub lived on for longer than the ${HA_MAX_HUB_LIFETIME_SECONDS}s allowed after the signal: $hub_lifetime"
            late=1
        fi
        [ "$late" -eq 0 ] || return 1
        log_info "✅ The transfer completed across the loss of hub $hub"
    fi
}

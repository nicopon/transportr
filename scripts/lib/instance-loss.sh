#!/bin/bash
# scripts/lib/instance-loss.sh - The loss of the hub that holds a transfer's bridge, and what came of it
#
# HA_KILL_BRIDGE_HUB_AT_SECONDS after the sender starts, the hub whose log says it pipes the transfer's
# data bridge is killed with SIGKILL: a crash, not a drain. The run then waits for the clients to end,
# up to TRANSFER_TIMEOUT_SECONDS after the sender started, and records what came of the transfer: what
# a lost instance does to a transfer in flight depends on the load balancer in front. The run judges
# the outcome only when the scenario names the one it expects (HA_INSTANCE_LOSS_EXPECT=completed);
# otherwise it fails only when the kill did not fall mid-transfer.
#
# Written to $OUTPUT_DIR:
#   instance-loss-events.log  the kill: which hub, its transfer, the sender alive or not, where the
#                             proxy's log stood
#   instance-loss.log         the outcome of each side, its delay after the kill, the lines received,
#                             and every request of the transfer the proxy forwarded after the kill
#   instance-loss.csv         the same outcome on one row, for a table over several runs

INSTANCE_LOSS_EVENTS="instance-loss-events.log"

# Run in the background once the sender has started; needs SENDER_PID, HUB_NAMES and HUB_PIDS.
start_bridge_hub_kill() {
    local at=$1
    local events="$OUTPUT_DIR/$INSTANCE_LOSS_EVENTS"
    : > "$events"
    (
        sleep "$at"
        local h hub="" pid="" transfer="" sender_alive=no proxy_line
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
        ps -p "$SENDER_PID" > /dev/null 2>&1 && sender_alive=yes
        proxy_line=$(wc -l < "$OUTPUT_DIR/proxy.log" | tr -d ' ')
        kill -9 "$pid" 2>/dev/null
        echo "killed hub=$hub pid=$pid transfer=$transfer at=$(date +%s) sender_alive=$sender_alive proxy_line=$proxy_line" >> "$events"
    ) &
}

# The value of key $2 on the kill line of the events file, $1.
kill_field() {
    sed -nE "s/^killed .*$2=([^ ]+).*/\1/p" "$1" | head -1
}

# The hubs whose structured log holds the grep pattern $1, as "a b". A hub's console log has none of
# the library's lines.
hubs_logging() {
    grep -l "$1" "$OUTPUT_DIR"/hub_*/hub*.log 2>/dev/null | sed -E 's#.*/hub_([a-z]+)/[^/]*$#\1#' | sort -u | tr '\n' ' '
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

# Waits for the sender and the receivers to end, up to TRANSFER_TIMEOUT_SECONDS after the sender
# started ($1, epoch seconds), then writes the record. Non-zero when the run set no scene, or when
# the outcome is not the one HA_INSTANCE_LOSS_EXPECT names.
observe_instance_loss() {
    local sender_started=$1
    local deadline=$(( sender_started + ${TRANSFER_TIMEOUT_SECONDS:?an instance loss run needs TRANSFER_TIMEOUT_SECONDS} ))
    local events="$OUTPUT_DIR/$INSTANCE_LOSS_EVENTS"
    local report="$OUTPUT_DIR/instance-loss.log"
    local pid sender_ended="" receivers_ended="" now

    log_step "Waiting for the clients to end (at most ${TRANSFER_TIMEOUT_SECONDS}s after the sender started)..."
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
        if { [ -n "$sender_ended" ] && [ -n "$receivers_ended" ]; } || [ "$now" -ge "$deadline" ]; then
            break
        fi
        sleep 1
    done

    if ! grep -q "^killed " "$events" 2>/dev/null; then
        log_error "❌ Setup error: no hub was killed ($(cat "$events" 2>/dev/null)); is a bridge piped by then?"
        return 1
    fi

    local killed_at hub transfer proxy_line sender_alive
    killed_at=$(kill_field "$events" at)
    hub=$(kill_field "$events" hub)
    transfer=$(kill_field "$events" transfer)
    proxy_line=$(kill_field "$events" proxy_line)
    sender_alive=$(kill_field "$events" sender_alive)

    local sender_outcome receiver_outcome lines=0 f
    sender_outcome=$(side_outcome "sender[0-9]*.log" "\[SENDER\]\[STATS\] Transfer .* complete:" "\[ERR\] Transfer .* failed")
    receiver_outcome=$(side_outcome "receiver[0-9]*.log" "\] Transfer completed\." "\] Critical error")
    for f in "$OUTPUT_DIR"/orders_*.csv; do
        [ -e "$f" ] && lines=$(( lines + $(wc -l < "$f" | tr -d ' ') ))
    done

    local sender_delay="still running" receiver_delay="still running"
    [ -n "$sender_ended" ] && sender_delay="$(( sender_ended - killed_at ))s"
    [ -n "$receivers_ended" ] && receiver_delay="$(( receivers_ended - killed_at ))s"

    # Every request of the transfer the proxy forwarded after the kill, in order: the data plane's
    # streams and the control plane's probe and heartbeat, each with the port of the hub it reached.
    local after requests refused bridges
    after=$(tail -n +"$(( proxy_line + 1 ))" "$OUTPUT_DIR/proxy.log" 2>/dev/null)
    requests=$(echo "$after" \
        | sed -nE "s#.*Proxying to http://localhost:([0-9]+)/api/(stream/$transfer/(send|receive)|client/[0-9a-f-]+/transfers/$transfer/(ping|heartbeat)).*#\3\4@\1#p" \
        | tr '\n' ' ')
    refused=$(echo "$after" | grep -c "Connection refused" || true)
    bridges=$(hubs_logging "BRIDGE: Piping $transfer:Data")

    local sender_hub receiver_hub
    sender_hub=$(hubs_logging "connected with groups \[senders")
    receiver_hub=$(hubs_logging "connected with groups \[receivers")
    sender_hub=${sender_hub% }
    receiver_hub=${receiver_hub% }
    bridges=${bridges% }

    {
        echo "health check: ${PROXY_HEALTH_CHECK:-none}, hubs: ${#HUB_NAMES[@]}"
        echo "registered: sender on ${sender_hub:-none}, receiver on ${receiver_hub:-none} (two hubs: it registered again after the kill)"
        echo "killed: hub $hub (transfer $transfer), $(( killed_at - sender_started ))s after the sender started, sender alive: $sender_alive"
        echo "sender: $sender_outcome, ended: $sender_delay after the kill"
        echo "receiver: $receiver_outcome, ended: $receiver_delay after the kill"
        echo "lines received: $lines of ${NUM_ITEMS:-2000000}"
        echo "hubs that piped the data bridge, before or after: ${bridges:-none}"
        echo "requests of the transfer after the kill: ${requests:-none}"
        echo "proxy errors 'Connection refused' after the kill: $refused"
    } | tee "$report"

    {
        echo "health_check,hubs,sender_hubs,receiver_hubs,killed_hub,sender,sender_delay,receiver,receiver_delay,lines,bridge_hubs,refused"
        echo "${PROXY_HEALTH_CHECK:-none},${#HUB_NAMES[@]},$sender_hub,$receiver_hub,$hub,\"$sender_outcome\",$sender_delay,\"$receiver_outcome\",$receiver_delay,$lines,$bridges,$refused"
    } > "$OUTPUT_DIR/instance-loss.csv"

    if [ "$sender_alive" != "yes" ]; then
        log_error "❌ Setup error: the sender had already ended when the hub was killed"
        return 1
    fi

    if [ "$HA_INSTANCE_LOSS_EXPECT" = "completed" ]; then
        if [ "$sender_outcome" != "completed" ] || [ "$receiver_outcome" != "completed" ] || [ "$lines" -ne "${NUM_ITEMS:-2000000}" ]; then
            log_error "❌ The transfer did not complete across the loss of hub $hub: sender $sender_outcome, receiver $receiver_outcome, $lines lines"
            return 1
        fi
        source "$SCRIPT_DIR/lib/items.sh"
        check_item_output || return 1
        log_info "✅ The transfer completed across the loss of hub $hub"
    fi
}

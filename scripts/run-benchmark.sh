#!/bin/bash
# scripts/run-benchmark.sh - Unified benchmark runner
#
# Usage: ./scripts/run-benchmark.sh [options] [scenario]
#
# Options:
#   --no-build   Skip solution build (use when already built)
#
# Scenarios:
#   default  - Dev mode (no auth)
#   oidc     - OIDC with TestIdp
#   data-plane-probe - OIDC, plus refusal checks against the live stream routes
#   chaos    - Network chaos simulation
#   nginx-default - Dev mode, through a stock nginx in a container
#   ha-redis - Redis State Store (no chaos)
#
# Examples:
#   ./scripts/run-benchmark.sh              # runs default
#   ./scripts/run-benchmark.sh oidc         # runs OIDC scenario
#   ./scripts/run-benchmark.sh --no-build oidc  # skip build

set -e

# Determine script directory and project root
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

# Load libraries
source "$SCRIPT_DIR/lib/common.sh"
source "$SCRIPT_DIR/lib/process.sh"
source "$SCRIPT_DIR/lib/memory.sh"

# Parse arguments
SKIP_BUILD=false
SCENARIO="default"

while [[ $# -gt 0 ]]; do
    case $1 in
        --no-build)
            SKIP_BUILD=true
            shift
            ;;
        *)
            SCENARIO="$1"
            shift
            ;;
    esac
done

SCENARIO_FILE="$SCRIPT_DIR/scenarios/${SCENARIO}.env"

if [ ! -f "$SCENARIO_FILE" ]; then
    log_error "Unknown scenario: $SCENARIO"
    log_info "Available scenarios:"
    ls -1 "$SCRIPT_DIR/scenarios/" | sed 's/\.env$//'
    exit 1
fi

# Load scenario configuration
source "$SCENARIO_FILE"

# Setup cleanup trap
cleanup() {
    cleanup_processes
    if [ "$ENABLE_IDP" == "true" ]; then
        stop_idp 2>/dev/null || true
    fi
    if [ "$ENABLE_CHAOS" == "true" ] || [ -n "$REDIS_PROXY_PORT" ]; then
        stop_toxiproxy 2>/dev/null || true
    fi
    if [ -n "$USE_REDIS" ]; then
        stop_redis 2>/dev/null || true
    fi
    if [ "$ENABLE_NGINX" == "true" ]; then
        stop_nginx 2>/dev/null || true
    fi
}
trap cleanup EXIT

# Banner
echo -e "${BLUE}=================================================="
echo "$SCENARIO_NAME"
echo "  Expected: $SCENARIO_EXPECTED"
echo "  Senders : $NUM_SENDERS"
echo "  Receivers: $NUM_RECEIVERS"
echo -e "==================================================${NC}"

# Prepare output directory
export OUTPUT_DIR="${OUTPUT_DIR:-output}"
rm -rf "$OUTPUT_DIR"
mkdir -p "$OUTPUT_DIR"

# Build solution (unless --no-build is set)
if [ "$SKIP_BUILD" = "false" ]; then
    log_step "Building solution (Release)..."
    "$SCRIPT_DIR/build_release.sh" > /dev/null
else
    log_step "Skipping build (--no-build)"
fi

# Start IDP if needed (external IDP only)
if [ "$ENABLE_IDP" == "true" ]; then
    source "$SCRIPT_DIR/lib/idp.sh"
    start_idp || exit 1
    acquire_tokens || exit 1
    export EnableAuth=true
    export Oidc__Authority="$IDP_URL"
fi

# Embedded IDP mode: Hub hosts its own IDP, clients acquire tokens themselves
if [ "$ENABLE_EMBEDDED_IDP" == "true" ]; then
    export EnableAuth=true
    export EnableEmbeddedIdp=true
fi

# Ensure test data exists
ensure_test_data ${NUM_ITEMS:-2000000}

if [ -n "$REDIS_PROXY_PORT" ] && [ -z "$USE_REDIS" ]; then
    log_error "REDIS_PROXY_PORT puts a proxy in front of the run's Redis, and needs USE_REDIS"
    exit 1
fi

# Start Toxiproxy if chaos mode is enabled, or if a proxy stands in front of Redis
if [ "$ENABLE_CHAOS" == "true" ] || [ -n "$REDIS_PROXY_PORT" ]; then
    source "$SCRIPT_DIR/lib/chaos.sh"
    start_toxiproxy || exit 1
fi

# Start Redis if needed
if [ -n "$USE_REDIS" ]; then
    source "$SCRIPT_DIR/lib/redis.sh"
    start_redis || exit 1
fi

if [ -n "$REDIS_PROXY_PORT" ]; then
    create_proxy redis_proxy "$REDIS_PROXY_PORT" "$REDIS_PORT" || exit 1
    log_info "Redis proxy on port $REDIS_PROXY_PORT, in front of $REDIS_PORT"
fi

# Configure environment
export HUB_PORT=${HUB_PORT:-5252}
export HUB_URL="http://localhost:$HUB_PORT"
export HEALTH_URL="http://localhost:$HUB_PORT/health"

# A byte stream has no items to count, and the clients refuse a setting that does: say so here, before
# anything starts, rather than from a client that fails to build.
if [ -n "$BYTE_STREAM_BATCH_BYTES" ] \
   && { [ -n "$BATCH_SIZE" ] || [ -n "$RECEIVE_MAX_ITEMS" ] || [ -n "$SOURCE_MAX_ITEMS" ] || [ -n "$CONSUME_ITEMS_PER_SECOND$CONSUME_HOLD_SECONDS" ]; }; then
    log_error "BATCH_SIZE, RECEIVE_MAX_ITEMS, SOURCE_MAX_ITEMS, CONSUME_ITEMS_PER_SECOND and CONSUME_HOLD_SECONDS count items and cannot be combined with BYTE_STREAM_BATCH_BYTES"
    exit 1
fi

# End-to-end encryption is set alike on both samples. The key of a run is generated here, held in this
# shell's environment and the samples', and never written or printed: a run that left it in a file fails.
if [ "$E2E_PRE_SHARED_KEY" == "true" ] && [ "$E2E_ENCRYPTION" != "true" ]; then
    log_error "E2E_PRE_SHARED_KEY needs E2E_ENCRYPTION=true"
    exit 1
fi
if [ -n "$ASSERT_PROTECTION" ]; then
    case "$ASSERT_PROTECTION" in
        None|Encrypted|EncryptedWithPreSharedKey) ;;
        *) log_error "Unknown ASSERT_PROTECTION: $ASSERT_PROTECTION (None, Encrypted or EncryptedWithPreSharedKey)"; exit 1 ;;
    esac
fi
if [ "$E2E_ENCRYPTION" == "true" ]; then
    export Sender__EndToEndEncryption=true
    export Receiver__EndToEndEncryption=true
fi
E2E_KEY=""
if [ "$E2E_PRE_SHARED_KEY" == "true" ]; then
    E2E_KEY=$(openssl rand -base64 32)
    export Sender__EndToEndPreSharedKey="$E2E_KEY"
    export Receiver__EndToEndPreSharedKey="$E2E_KEY"
fi

# Sender configuration
export Sender__HubUrl="$HUB_URL"
export Sender__EnableAuth="${ENABLE_AUTH:-false}"
if [ -n "$BATCH_SIZE" ]; then
    export Sender__BatchSize="$BATCH_SIZE"
fi
export Sender__BatchFlushIntervalMs="$BATCH_FLUSH_INTERVAL_MS"
# Only exported when a scenario asks for it; unset means the historical unbounded sender.
if [ -n "$MAX_IN_FLIGHT_BATCHES" ]; then
    export Sender__MaxInFlightBatches="$MAX_IN_FLIGHT_BATCHES"
fi
# Unset keeps the client's own bound. Raised for a receiver that a scenario parks for longer than that.
if [ -n "$ACKNOWLEDGEMENT_TIMEOUT_SECONDS" ]; then
    export Sender__AcknowledgementTimeoutSeconds="$ACKNOWLEDGEMENT_TIMEOUT_SECONDS"
fi
# Unset leaves each client on its default policy, which prefers a WebSocket and falls back to segments.
if [ -n "$WRITE_TRANSPORT" ]; then
    export Sender__WriteTransport="$WRITE_TRANSPORT"
fi
# Unset sends the whole source file; set, the sender stops after that many items, which lets a run
# transfer a prefix of data/orders.bin.
if [ -n "$SOURCE_MAX_ITEMS" ]; then
    export Sender__MaxItems="$SOURCE_MAX_ITEMS"
fi
export Sender__SourceFilePath="$PROJECT_ROOT/data/orders.bin"
export Sender__Group="senders"
export Sender__OutputDirectory="$OUTPUT_DIR"

# Sender Auth (for automatic token acquisition)
if [ -n "$SENDER_AUTH_CLIENTID" ]; then
    export Sender__Auth__TokenEndpoint="http://localhost:$HUB_PORT/connect/token"
    export Sender__Auth__ClientId="$SENDER_AUTH_CLIENTID"
    export Sender__Auth__ClientSecret="$SENDER_AUTH_SECRET"
    export Sender__Auth__Scope="$SENDER_AUTH_SCOPE"
fi

# Only exported when a scenario asks for it; unset means one transfer, opened at once.
if [ -n "$SENDER_PARALLELISM" ]; then
    export SENDER__PARALLELISM="$SENDER_PARALLELISM"
fi
if [ -n "$SENDER_TRANSFER_STAGGER_SECONDS" ]; then
    export Sender__TransferStaggerSeconds="$SENDER_TRANSFER_STAGGER_SECONDS"
fi

# Receiver configuration
export Receiver__HubUrl="$HUB_URL"
export Receiver__EnableAuth="${ENABLE_AUTH:-false}"
if [ -n "$BATCH_SIZE" ]; then
    export Receiver__BatchSize="$BATCH_SIZE"
fi
export Receiver__OutputDirectory="$OUTPUT_DIR"
export Receiver__Group="receivers"

if [ -n "$WRITE_TRANSPORT" ]; then
    export Receiver__WriteTransport="$WRITE_TRANSPORT"
fi

# Receive buffer capacity and consumer pacing - only exported when a scenario asked for them, so
# every other run keeps the client defaults.
if [ -n "$RECEIVE_MAX_ITEMS" ]; then
    export Receiver__ReceiveMaxItems="$RECEIVE_MAX_ITEMS"
fi
if [ -n "$RECEIVE_MAX_BYTES" ]; then
    export Receiver__ReceiveMaxBytes="$RECEIVE_MAX_BYTES"
fi
if [ -n "$CONSUME_ITEMS_PER_SECOND" ]; then
    export Receiver__ConsumeItemsPerSecond="$CONSUME_ITEMS_PER_SECOND"
fi
if [ -n "$CONSUME_HOLD_SECONDS" ]; then
    export Receiver__ConsumeHoldSeconds="$CONSUME_HOLD_SECONDS"
fi

# The byte-stream mode: the one figure it needs is the budget of a batch, and the samples take it on both
# ends. Unset, the clients carry items; the batch size of those does not exist in this mode.
if [ -n "$BYTE_STREAM_BATCH_BYTES" ]; then
    export Sender__ByteStreamBatchBytes="$BYTE_STREAM_BATCH_BYTES"
    export Receiver__ByteStreamBatchBytes="$BYTE_STREAM_BATCH_BYTES"
fi

# Receiver Auth (for automatic token acquisition)
if [ -n "$RECEIVER_AUTH_CLIENTID" ]; then
    export Receiver__Auth__TokenEndpoint="http://localhost:$HUB_PORT/connect/token"
    export Receiver__Auth__ClientId="$RECEIVER_AUTH_CLIENTID"
    export Receiver__Auth__ClientSecret="$RECEIVER_AUTH_SECRET"
    export Receiver__Auth__Scope="$RECEIVER_AUTH_SCOPE"
fi

# The sample hub's inactivity and shutdown bounds. Unset, it keeps the library's and the host's own.
if [ -n "$TRANSFER_INACTIVITY_TIMEOUT_SECONDS" ]; then
    export TRANSFER_INACTIVITY_TIMEOUT_SECONDS
fi
if [ -n "$DRAIN_TIMEOUT_SECONDS" ]; then
    export DRAIN_TIMEOUT_SECONDS
fi
if [ -n "$SHUTDOWN_TIMEOUT_SECONDS" ]; then
    export SHUTDOWN_TIMEOUT_SECONDS
fi

# Logging
export Logging__LogLevel__Default="Information"
export Logging__LogLevel__TransportR="Information"
export ShowProgress=true

if [ -n "$HA_KILL_BRIDGE_HUB_AT_SECONDS" ] && [ "$ENABLE_HA" != "true" ]; then
    log_error "HA_KILL_BRIDGE_HUB_AT_SECONDS takes down one hub of several, and needs ENABLE_HA=true"
    exit 1
fi
if [ -n "$HA_KILL_SIGNAL" ] && [ -z "$HA_KILL_BRIDGE_HUB_AT_SECONDS" ]; then
    log_error "HA_KILL_SIGNAL names what takes a hub down, and needs HA_KILL_BRIDGE_HUB_AT_SECONDS"
    exit 1
fi
if [ -n "$HA_KILL_SIGNAL" ] && [ "$HA_KILL_SIGNAL" != "KILL" ] && [ "$HA_KILL_SIGNAL" != "TERM" ]; then
    log_error "Unknown HA_KILL_SIGNAL: $HA_KILL_SIGNAL (KILL or TERM)"
    exit 1
fi
if [ -n "$HA_INSTANCE_LOSS_EXPECT" ] && [ -z "$HA_KILL_BRIDGE_HUB_AT_SECONDS" ]; then
    log_error "HA_INSTANCE_LOSS_EXPECT judges the loss of a hub, and needs HA_KILL_BRIDGE_HUB_AT_SECONDS"
    exit 1
fi
if [ -n "$HA_INSTANCE_LOSS_EXPECT" ] && [ "$HA_INSTANCE_LOSS_EXPECT" != "completed" ]; then
    log_error "HA_INSTANCE_LOSS_EXPECT=$HA_INSTANCE_LOSS_EXPECT: 'completed' is the only outcome a run can expect"
    exit 1
fi
if [ -n "$HA_MAX_STALL_SECONDS$HA_MAX_HUB_LIFETIME_SECONDS" ] && [ "$HA_INSTANCE_LOSS_EXPECT" != "completed" ]; then
    log_error "HA_MAX_STALL_SECONDS and HA_MAX_HUB_LIFETIME_SECONDS bound a transfer that completes, and need HA_INSTANCE_LOSS_EXPECT=completed"
    exit 1
fi

if [ -n "$REDIS_FAULT_AT_SECONDS" ]; then
    if [ "$ENABLE_HA" != "true" ] || [ -z "$USE_REDIS" ]; then
        log_error "REDIS_FAULT_AT_SECONDS fails the store the hubs share, and needs ENABLE_HA=true and USE_REDIS"
        exit 1
    fi
    if [ -n "$HA_KILL_BRIDGE_HUB_AT_SECONDS" ]; then
        log_error "REDIS_FAULT_AT_SECONDS and HA_KILL_BRIDGE_HUB_AT_SECONDS are each one fault, and a run takes one"
        exit 1
    fi
    case "$REDIS_FAULT" in
        outage)
            if [ -z "$REDIS_PROXY_PORT" ] || [ -z "$REDIS_OUTAGE_SECONDS" ]; then
                log_error "REDIS_FAULT=outage cuts the proxy in front of Redis, and needs REDIS_PROXY_PORT and REDIS_OUTAGE_SECONDS"
                exit 1
            fi ;;
        flush)
            if [ "$ENABLE_CHAOS" != "true" ] || [ -n "$REDIS_OUTAGE_SECONDS" ]; then
                log_error "REDIS_FAULT=flush closes the clients' connections through the hub proxy: it needs ENABLE_CHAOS=true and takes no REDIS_OUTAGE_SECONDS"
                exit 1
            fi ;;
        *) log_error "Unknown REDIS_FAULT: $REDIS_FAULT (outage or flush)"; exit 1 ;;
    esac
    if [ -n "$REDIS_FAULT_EXPECT" ] && [ "$REDIS_FAULT_EXPECT" != "completed" ]; then
        log_error "REDIS_FAULT_EXPECT=$REDIS_FAULT_EXPECT: 'completed' is the only outcome a run can expect"
        exit 1
    fi
elif [ -n "$REDIS_FAULT$REDIS_OUTAGE_SECONDS$REDIS_FAULT_EXPECT$REDIS_FAULT_ON_PARKED_TRANSFER" ]; then
    log_error "REDIS_FAULT, REDIS_OUTAGE_SECONDS, REDIS_FAULT_EXPECT and REDIS_FAULT_ON_PARKED_TRANSFER describe a fault, and need REDIS_FAULT_AT_SECONDS"
    exit 1
fi

# nginx fronts a single hub: HA and chaos each place their own proxy in the clients' path
if [ "$ENABLE_NGINX" == "true" ] && { [ "$ENABLE_HA" == "true" ] || [ "$ENABLE_CHAOS" == "true" ]; }; then
    log_error "ENABLE_NGINX stands in front of a single hub and cannot be combined with ENABLE_HA or ENABLE_CHAOS"
    exit 1
fi

# Start Infrastructure
if [ "$ENABLE_HA" == "true" ]; then
    # Hubs a, b, c... on ports 5001, 5002, 5003..., all behind the TestProxy on 5000.
    # HUB_PIDS[i] is the process of HUB_NAMES[i]. Indexed arrays only: macOS runs bash 3.2.
    HUB_COUNT=${HUB_COUNT:-2}
    HUB_LETTERS=(a b c d e f)
    if [ "$HUB_COUNT" -lt 1 ] || [ "$HUB_COUNT" -gt ${#HUB_LETTERS[@]} ]; then
        log_error "HUB_COUNT must be between 1 and ${#HUB_LETTERS[@]}, not $HUB_COUNT"
        exit 1
    fi
    HUB_NAMES=("${HUB_LETTERS[@]:0:$HUB_COUNT}")
    HUB_PIDS=()
    hub_ports=""
    for ((h=0; h<HUB_COUNT; h++)); do
        hub_ports="${hub_ports:+$hub_ports,}$((5001 + h))"
    done
    log_info "Starting HA Infrastructure (TestProxy + $HUB_COUNT Hubs, health check: ${PROXY_HEALTH_CHECK:-none}${PROXY_HEALTH_PATH:+ on $PROXY_HEALTH_PATH})..."

    # 1. Start Test Proxy
    log_step "Starting TestProxy (5000)..."
    PROXY_LOAD_BALANCING="$PROXY_LOAD_BALANCING" PROXY_UPGRADE="$PROXY_UPGRADE" \
    PROXY_HUB_PORTS="$hub_ports" PROXY_HEALTH_CHECK="$PROXY_HEALTH_CHECK" PROXY_HEALTH_PATH="$PROXY_HEALTH_PATH" \
    dotnet tests/TransportR.TestProxy/bin/Release/net10.0/TransportR.TestProxy.dll > "$OUTPUT_DIR/proxy.log" 2>&1 &
    PROXY_PID=$!
    register_pid $PROXY_PID
    sleep 2
    if ! kill -0 $PROXY_PID 2>/dev/null; then
        log_error "❌ Error: the TestProxy did not stay up. proxy.log:"
        cat "$OUTPUT_DIR/proxy.log" >&2
        exit 1
    fi

    # 2. Start the hubs
    for ((h=0; h<HUB_COUNT; h++)); do
        hub=${HUB_NAMES[$h]}
        port=$((5001 + h))
        log_step "Starting Hub $hub ($port)..."
        mkdir -p "$OUTPUT_DIR/hub_$hub"
        USE_TEST_PROXY="http://localhost:5000" HUB_PORT=$port ASPNETCORE_URLS="http://localhost:$port" OUTPUT_DIR="$OUTPUT_DIR/hub_$hub" \
        dotnet samples/DataHub/bin/Release/net10.0/DataHub.dll > "$OUTPUT_DIR/hub_$hub.log" 2>&1 &
        HUB_PIDS[$h]=$!
        register_pid ${HUB_PIDS[$h]}
    done

    # Override URLs for clients to point to Proxy
    export HUB_URL="http://localhost:5000"
    export Sender__HubUrl="$HUB_URL"
    export Receiver__HubUrl="$HUB_URL"
    export HEALTH_URL="http://localhost:5000/health"
    for ((h=0; h<HUB_COUNT; h++)); do
        wait_for_url "http://localhost:$((5001 + h))/health" "Hub ${HUB_NAMES[$h]}" || exit 1
    done
else
    # Standard Single Hub Start
    start_hub || exit 1

    if [ "$ENABLE_NGINX" == "true" ]; then
        source "$SCRIPT_DIR/lib/nginx.sh"
        start_nginx || exit 1
    fi
fi

# Setup chaos proxy after hub is ready
if [ "$ENABLE_CHAOS" == "true" ]; then
    create_hub_proxy || exit 1
    
    # Override client URLs to use proxy. Only the .env files set CHAOS_CLIENTS: a fault that hits
    # one end while the other stays on the direct route is a different fault from one that hits both.
    case "${CHAOS_CLIENTS:-both}" in
        both)     PROXIED_CLIENTS="sender receiver" ;;
        sender)   PROXIED_CLIENTS="sender" ;;
        receiver) PROXIED_CLIENTS="receiver" ;;
        *) log_error "Unknown CHAOS_CLIENTS: $CHAOS_CLIENTS (both, sender or receiver)"; exit 1 ;;
    esac
    for client in $PROXIED_CLIENTS; do
        case "$client" in
            sender)   export Sender__HubUrl="http://localhost:$HUB_PROXY_PORT" ;;
            receiver) export Receiver__HubUrl="http://localhost:$HUB_PROXY_PORT" ;;
        esac
    done
    log_info "Through Toxiproxy (port $HUB_PROXY_PORT): $PROXIED_CLIENTS"

    case "${CHAOS_PROGRAM:-loop}" in
        loop) start_chaos_injection ;;
        hold) ;;  # started below, once the sender is running
        none) ;;  # the proxy is there for a fault the run injects itself
        *) log_error "Unknown CHAOS_PROGRAM: $CHAOS_PROGRAM (loop, hold or none)"; exit 1 ;;
    esac
fi

# Start Receivers
start_receivers "$NUM_RECEIVERS"

if [ "$ASSERT_TRANSFER_AFFINITY" == "true" ]; then
    source "$SCRIPT_DIR/lib/affinity.sh"
    assert_receivers_on_distinct_hubs || exit 1
fi

# Start Sender
start_sender
SENDER_STARTED_AT=$(date +%s)

# A run that takes down the hub holding the bridge records what came of the transfer, judges it when the
# scenario names the outcome it expects, and ends here.
if [ -n "$HA_KILL_BRIDGE_HUB_AT_SECONDS" ]; then
    source "$SCRIPT_DIR/lib/instance-loss.sh"
    start_bridge_hub_kill "$HA_KILL_BRIDGE_HUB_AT_SECONDS"
    observe_instance_loss "$SENDER_STARTED_AT" || exit 1
    log_info "✅ $SCENARIO_NAME recorded: $OUTPUT_DIR/instance-loss.log"
    exit 0
fi

# A run that fails the shared store records what came of the transfer, judges it when the scenario names the
# outcome it expects, and ends here.
if [ -n "$REDIS_FAULT_AT_SECONDS" ]; then
    source "$SCRIPT_DIR/lib/instance-loss.sh"
    source "$SCRIPT_DIR/lib/store-outage.sh"
    start_store_fault
    observe_store_fault "$SENDER_STARTED_AT" || exit 1
    log_info "✅ $SCENARIO_NAME recorded: $OUTPUT_DIR/store-outage.log"
    exit 0
fi

if [ "$ENABLE_CHAOS" == "true" ] && [ "${CHAOS_PROGRAM:-loop}" == "hold" ]; then
    start_hold_injection "${CHAOS_HOLD_START_SECONDS:?}" "${CHAOS_HOLD_SECONDS:?}"
fi

# Data plane probe: runs against the live transfer, so it has to sit between the sender starting
# and the wait for completion.
if [ "$PROBE_DATA_PLANE" == "true" ]; then
    source "$SCRIPT_DIR/lib/probe.sh"
    probe_data_plane || exit 1
fi

# A run that is meant to fail is judged on how it failed, and ends here.
if [ "$EXPECT_TRANSFER_FAILURE" == "true" ]; then
    source "$SCRIPT_DIR/lib/transport.sh"
    expect_transfer_failure || exit 1
    log_info "✅ $SCENARIO_NAME PASSED! The transfer failed as expected."
    exit 0
fi

# Memory sampling: on when the scenario asks to be measured, and implied by declaring a ceiling
if [ "$SAMPLE_RSS" == "true" ] || [ -n "$MAX_RECEIVER_RSS_MB" ] || [ -n "$MAX_SENDER_RSS_MB" ]; then
    for rpid in "${RECEIVER_PIDS[@]}"; do sample_rss_for receiver "$rpid"; done
    if [ -n "$SENDER_PID" ]; then sample_rss_for sender "$SENDER_PID"; fi
    start_rss_sampler
fi

# Wait for receivers to complete. A scenario that expects a fault to be survived declares a
# deadline: without one, a receiver whose sender gave up is only released by the hub's bridge
# timeout, minutes later, and the run reads as hung rather than failed.
if ! wait_for_receivers; then
    log_error "--- What the sender said ---"
    if [ -n "$SENDER_PID" ] && ps -p "$SENDER_PID" > /dev/null 2>&1; then
        log_error "Sender is still running."
    fi
    grep -h "TRANSFER FAILED\|failed\|Failed" "$OUTPUT_DIR"/sender*.log 2>/dev/null | sort -u | head -n 5
    log_error "-----------------------------"
    if [ "$ASSERT_TRANSFER_AFFINITY" == "true" ]; then
        log_error "--- Where the streams went ---"
        check_stream_routing || true
        log_error "------------------------------"
    fi
    exit 1
fi
if ! wait_for_sender; then
    log_error "❌ Error: the sender was still running ${SENDER_EXIT_WAIT_SECONDS}s after the receivers finished"
    exit 1
fi
stop_rss_sampler

# Validation
echo -e "${GREEN}==================================================${NC}"
log_info "Benchmark completed."

# A byte stream has no lines to count: its output is the source file, judged on its size and its hash.
if [ -n "$BYTE_STREAM_BATCH_BYTES" ]; then
    source "$SCRIPT_DIR/lib/byte-stream.sh"
    check_byte_stream_output || exit 1
else
    source "$SCRIPT_DIR/lib/items.sh"
    check_item_output || exit 1
fi

# A single fault is only a test if it fell while the transfer was under way. Both moments are
# recorded with the sender's liveness by start_hold_injection; a hold that fired after the sender
# had finished proves nothing, whatever the verdict.
if [ "$ENABLE_CHAOS" == "true" ] && [ "${CHAOS_PROGRAM:-loop}" == "hold" ]; then
    events="$OUTPUT_DIR/chaos-events.log"
    if ! grep -q "^held sender_alive=yes" "$events" 2>/dev/null \
       || ! grep -q "^released sender_alive=yes" "$events" 2>/dev/null; then
        log_error "❌ Error: the fault did not fall mid-transfer. chaos-events.log:"
        cat "$events" >&2 2>/dev/null
        exit 1
    fi
    log_info "Fault landed mid-transfer: $(tr '\n' ';' < "$events")"
fi

# Every stream request of a transfer belongs on the hub that holds its bridge, and neither the line
# counts nor the senders' verdict looks at where a request went.
if [ "$ASSERT_TRANSFER_AFFINITY" == "true" ]; then
    check_stream_routing || { log_error "❌ Error: the streams of a transfer did not all reach the hub that holds it"; exit 1; }
    log_info "Streams of each transfer reached a single hub."
fi

assert_peak_rss receiver "$MAX_RECEIVER_RSS_MB" || exit 1
assert_peak_rss sender "$MAX_SENDER_RSS_MB" || exit 1

# A finished transfer whose handle was released leaves the client's registry. A client still
# holding one has leaked it, and no line count or memory ceiling would say so.
for role in SENDER RECEIVER; do
    live_line=$(wait_for_log_lines "\[$role\]\[SESSIONS\]" | tail -1)
    if [ -z "$live_line" ]; then
        log_error "❌ Error: $role never reported its live session count"
        exit 1
    fi
    live_count=$(echo "$live_line" | sed -E 's/.*\[SESSIONS\] ([0-9]+) live.*/\1/')
    if [ "$live_count" != "0" ]; then
        log_error "❌ Error: $role still holds $live_count transfer(s) after completion"
        exit 1
    fi
done
log_info "Sessions released: sender and receiver both hold 0 transfers."

# The receiver writes every row before the sender learns whether its Complete was acknowledged, so
# a transfer that failed still leaves a full CSV and an empty session registry behind. Neither the
# line count nor the two checks above can tell that apart from a success - only the sender's own
# verdict can, and it is logged once per sender on the path where CompleteAsync returned.
# Counted by distinct transfer id because OUTPUT_DIR holds both the console capture and the
# structured log, and every line appears in both.
completed_key='s/.*\[SENDER\]\[STATS\] Transfer ([0-9a-zA-Z]+) complete:.*/\1/'
completed_senders=$(wait_for_log_lines "\[SENDER\]\[STATS\] Transfer .* complete:" "$NUM_SENDERS" "$completed_key" \
    | sed -E "$completed_key" | sort -u | wc -l | tr -d ' ')

if [ "$completed_senders" -ne "$NUM_SENDERS" ]; then
    log_error "❌ Error: $completed_senders of $NUM_SENDERS sender(s) reported a completed transfer"
    grep -h "TRANSFER FAILED" "$OUTPUT_DIR"/*.log 2>/dev/null | sort -u | head -n 5
    exit 1
fi
log_info "Senders acknowledged: $completed_senders of $NUM_SENDERS reported a completed transfer."

# What carried the write streams is as much a result as the line count: a run that fell back to
# segments delivers every line too.
if [ -n "$ASSERT_WRITE_TRANSPORT" ] || [ "$EXPECT_WRITE_FALLBACK" == "true" ] || [ "$EXPECT_WEBSOCKET_REOPENED" == "true" ]; then
    source "$SCRIPT_DIR/lib/transport.sh"
    check_write_transport || exit 1
fi

if [ "$EXPECT_RESUME" == "true" ]; then
    source "$SCRIPT_DIR/lib/transport.sh"
    check_resume || exit 1
fi

# The level each end says its transfers ran at is as much a result as the line count: a client that
# silently sent in clear delivers every line too.
if [ -n "$ASSERT_PROTECTION" ]; then
    source "$SCRIPT_DIR/lib/transport.sh"
    source "$SCRIPT_DIR/lib/protection.sh"
    check_protection || exit 1
fi

if [ -n "$E2E_KEY" ]; then
    source "$SCRIPT_DIR/lib/protection.sh"
    check_key_absent || exit 1
fi

if [ -n "$BYTE_STREAM_BATCH_BYTES" ]; then
    log_info "✅ $SCENARIO_NAME PASSED! Total: $TOTAL_BYTES bytes, identical to the source."
else
    log_info "✅ $SCENARIO_NAME PASSED! Total: $TOTAL_LINES lines."
fi

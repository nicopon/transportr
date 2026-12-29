#!/usr/bin/env bash
# scripts/test-all.sh - All-in-one integration test runner
#
# This script runs all benchmark scenarios sequentially to validate non-regression.
#
# Usage: ./scripts/test-all.sh
#
# Steps:
#   1. Initialize test data (2,000,000 orders) and download tools
#   2. Build solution in Release mode
#   3. Run all scenarios: default, embedded-idp, oidc, data-plane-probe, chaos, chaos-bounded,
#      chaos-cut-sender, chaos-cut-receiver, slow-receiver, byte-stream, byte-stream-cut-sender,
#      byte-stream-cut-receiver, byte-stream-segments, byte-stream-segments-cut-sender,
#      byte-stream-oidc, byte-stream-parallel, nginx-default, nginx-ws, ha-redis, byte-stream-ha-redis, ha-no-shared-state,
#      ha-transfer-affinity, ha-instance-loss, ha-drain, ha-drain-segments, ha-store-outage,
#      ha-store-outage-parked (three minutes), then those of the write transports: segments-default, segments-chaos-cut-sender, ws-upgrade-refused, ws-required-refused, ws-held, ws-held-late, ws-cut,
#      parked-receiver-segments, parked-receiver (the last two take about eight minutes each)
#
# A scenario that fails leaves its console and its output directory under artifacts/test-all/<start time>/.
#

set -e

# Determine script directory and project root
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Scenarios to run (in order)
SCENARIOS="default sealed embedded-idp oidc data-plane-probe chaos chaos-bounded chaos-cut-sender chaos-cut-receiver slow-receiver byte-stream byte-stream-cut-sender byte-stream-sealed-cut-sender byte-stream-cut-receiver byte-stream-segments byte-stream-segments-cut-sender byte-stream-oidc byte-stream-parallel nginx-default nginx-ws ha-redis byte-stream-ha-redis ha-no-shared-state ha-transfer-affinity ha-instance-loss ha-drain ha-drain-segments ha-store-outage ha-store-outage-parked segments-default segments-chaos-cut-sender ws-upgrade-refused ws-required-refused ws-held ws-held-late ws-cut parked-receiver-segments parked-receiver"

# Track results
FAILED=0
PASSED=0
RESULTS=""
START_TIME=$(date +%s)
FAILURES_DIR="artifacts/test-all/$(date +%Y%m%d-%H%M%S)"

# Banner
echo -e "${BLUE}══════════════════════════════════════════════════════════════${NC}"
echo -e "${BLUE}  TransportR - Integration Test Suite${NC}"
echo -e "${BLUE}══════════════════════════════════════════════════════════════${NC}"
echo ""
echo "Scenarios to run: ${SCENARIOS}"
echo ""

# Step 1: Initialization
echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${YELLOW}Step 1/3: Initialization${NC}"
echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"

if ! "$SCRIPT_DIR/init.sh"; then
    echo -e "${RED}❌ Initialization failed${NC}"
    exit 1
fi
echo -e "${GREEN}✅ Initialization complete${NC}"
echo ""

# Step 2: Build
echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${YELLOW}Step 2/3: Build${NC}"
echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"

if ! "$SCRIPT_DIR/build_release.sh"; then
    echo -e "${RED}❌ Build failed${NC}"
    exit 1
fi
echo -e "${GREEN}✅ Build complete${NC}"
echo ""

# Step 3: Run all scenarios
echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${YELLOW}Step 3/3: Running Scenarios${NC}"
echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo ""

for scenario in $SCENARIOS; do
    echo -e "${BLUE}▶ Running scenario: ${scenario}${NC}"
    
    SCENARIO_START=$(date +%s)
    KEPT_DIR="$FAILURES_DIR/$scenario"
    mkdir -p "$KEPT_DIR"
    
    # Not a pipe into tee: the shell would wait for every process that still holds it, and a
    # background injector may outlive its scenario.
    # Disable set -e temporarily to capture failure
    set +e
    "$SCRIPT_DIR/run-benchmark.sh" --no-build "$scenario" > >(tee "$KEPT_DIR/console.log") 2>&1
    EXIT_CODE=$?
    set -e
    
    SCENARIO_END=$(date +%s)
    DURATION=$((SCENARIO_END - SCENARIO_START))
    
    if [ $EXIT_CODE -eq 0 ]; then
        RESULTS="${RESULTS}  - ${scenario}: ✅ PASSED (${DURATION}s)\n"
        PASSED=$((PASSED + 1))
        rm -rf "$KEPT_DIR"
        echo -e "${GREEN}✅ Scenario '${scenario}' PASSED (${DURATION}s)${NC}"
    else
        RESULTS="${RESULTS}  - ${scenario}: ❌ FAILED (${DURATION}s), kept in ${KEPT_DIR}\n"
        FAILED=$((FAILED + 1))
        # The next scenario empties the output directory.
        if [ -d "${OUTPUT_DIR:-output}" ]; then
            mv "${OUTPUT_DIR:-output}" "$KEPT_DIR/output"
        fi
        echo -e "${RED}❌ Scenario '${scenario}' FAILED (${DURATION}s)${NC}"
    fi
    
    echo ""
done

# Summary
END_TIME=$(date +%s)
TOTAL_DURATION=$((END_TIME - START_TIME))

echo -e "${BLUE}══════════════════════════════════════════════════════════════${NC}"
echo -e "${BLUE}  Test Summary${NC}"
echo -e "${BLUE}══════════════════════════════════════════════════════════════${NC}"
echo ""
echo "Results:"
echo -e "$RESULTS"
echo "Total: ${PASSED} passed, ${FAILED} failed"
echo "Duration: ${TOTAL_DURATION}s"
echo ""

if [ $FAILED -eq 0 ]; then
    rmdir "$FAILURES_DIR" 2>/dev/null || true
    echo -e "${GREEN}══════════════════════════════════════════════════════════════${NC}"
    echo -e "${GREEN}  ✅ ALL TESTS PASSED${NC}"
    echo -e "${GREEN}══════════════════════════════════════════════════════════════${NC}"
    exit 0
else
    echo -e "${RED}══════════════════════════════════════════════════════════════${NC}"
    echo -e "${RED}  ❌ SOME TESTS FAILED${NC}"
    echo -e "${RED}══════════════════════════════════════════════════════════════${NC}"
    exit 1
fi

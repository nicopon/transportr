#!/bin/bash
# scripts/lib/items.sh - Judging a run of the items mode
#
# data/orders.bin carries OrderId = 0..N-1 in that order, and the receiver writes it as the first
# column. A line count alone lets a duplicate make up for a missing item; the order of the ids does not.

# Line n of the CSV file $1 holds OrderId n - 1. Prints the first line that does not.
# A truncated file passes: the caller counts the lines.
check_item_order() {
    local fault
    # perl rather than awk: as fast as wc -l, where awk takes seconds to read 2M lines.
    if ! fault=$(LC_ALL=C perl -ne '
        next if index($_, ($. - 1) . ",") == 0;
        chomp;
        printf "line %d holds OrderId \"%s\", expected %d", $., (split /,/, $_, 2)[0] // "", $. - 1;
        exit 1;
    ' < "$1"); then
        log_error "❌ Error: $(basename "$1") is not the source's items in order: ${fault:-the check could not run}"
        return 1
    fi
}

# Every receiver wrote one file, and each holds every item of the source, once and in order. Sets
# TOTAL_LINES to what they hold.
check_item_output() {
    local expected_files=$NUM_SENDERS
    local expected_lines=${NUM_ITEMS:-2000000}
    local found_files
    found_files=$(find "$OUTPUT_DIR" -name "orders_*.csv" 2>/dev/null | wc -l | tr -d ' ')

    if [ "$found_files" -ne "$expected_files" ]; then
        log_error "❌ Error: Expected $expected_files CSV files, found $found_files"
        return 1
    fi

    local files=("$OUTPUT_DIR"/orders_*.csv)
    local order_pids=()
    local f
    for f in "${files[@]}"; do
        check_item_order "$f" &
        order_pids+=($!)
    done

    # Both verdicts of every file are given before the run fails: the count says how many items are
    # wrong, the order says where the first one is.
    TOTAL_LINES=0
    local failed=0
    local i lines
    for i in "${!files[@]}"; do
        f=${files[$i]}
        lines=$(wc -l < "$f" | tr -d ' ')
        echo "File $(basename "$f"): $lines lines"

        if [ "$lines" -ne "$expected_lines" ]; then
            log_error "❌ Error: $(basename "$f") has $lines lines (expected $expected_lines)"
            failed=1
        fi
        wait "${order_pids[$i]}" || failed=1
        TOTAL_LINES=$((TOTAL_LINES + lines))
    done

    if [ "$failed" -ne 0 ]; then
        log_error "--- Receiver Log Tail ---"
        tail -n 20 "$OUTPUT_DIR/receiver.log" 2>/dev/null
        log_error "-------------------------"
        return 1
    fi
    log_info "Items: each file holds the source's, once each and in order."
}

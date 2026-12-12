#!/usr/bin/env bash
#
# T2 acceptance test: the same load against both Redis layouts.
# Prints the naive numbers, then the fixed numbers, on the same data.
set -uo pipefail

ALERTS=${ALERTS:-100000}
SYMBOL=${SYMBOL:-LOADTEST}
SECONDS_NAIVE=${SECONDS_NAIVE:-10}
SECONDS_FIXED=${SECONDS_FIXED:-10}
RATE_NAIVE=${RATE_NAIVE:-50}
RATE_FIXED=${RATE_FIXED:-2000}

echo "== T2: $ALERTS alerts on one symbol =="
echo
echo "-- naive: one Hash per symbol, every price scans every alert --"
node loadtest/bench-engine.mjs --store=hash --alerts="$ALERTS" --symbol="$SYMBOL" \
  --rate="$RATE_NAIVE" --seconds="$SECONDS_NAIVE"
echo
echo "-- fixed: sorted sets, every price asks only for the alerts it crosses --"
node loadtest/bench-engine.mjs --store=zset --alerts="$ALERTS" --symbol="$SYMBOL" \
  --rate="$RATE_FIXED" --seconds="$SECONDS_FIXED"

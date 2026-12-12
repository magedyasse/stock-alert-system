#!/usr/bin/env bash
#
# T1 acceptance test: an alert survives a Redis outage, and the client retry
# does not create a duplicate.
#
# Run it twice: once with the API in naive mode, once in outbox mode.
#   ALERT_MODE=naive  ./scripts/t1-redis-outage.sh
#   ALERT_MODE=outbox ./scripts/t1-redis-outage.sh
#
# The defaults drive docker compose. To run against services started by hand,
# override PSQL_CMD, REDIS_CLI_CMD, STOP_REDIS, START_REDIS and WORKER_ONCE.
set -uo pipefail

API=${API:-http://localhost:8000}
PSQL_CMD=${PSQL_CMD:-docker compose exec -T postgres psql -U postgres -d alerts -tAq -c}
REDIS_CLI_CMD=${REDIS_CLI_CMD:-docker compose exec -T redis redis-cli}
STOP_REDIS=${STOP_REDIS:-docker compose stop redis}
START_REDIS=${START_REDIS:-docker compose start redis}
WORKER_ONCE=${WORKER_ONCE:-docker compose exec -T outbox-worker php artisan outbox:work --once}
SYMBOL=T1TEST

sql() { eval "$PSQL_CMD \"$1\"" | tr -d '[:space:]'; }
rcli() { eval "$REDIS_CLI_CMD $*"; }

post_alert() {
  curl -s -o /tmp/t1-body.json -w '%{http_code}' --max-time 20 \
    -X POST "$API/api/alerts" \
    -H 'Content-Type: application/json' -H 'Accept: application/json' \
    -d "{\"user_id\":$1,\"symbol\":\"$SYMBOL\",\"target_price\":$2,\"direction\":\"above\"}"
}

MODE=$(curl -s --max-time 10 "$API/api/health" | sed -n 's/.*"alert_mode":"\([a-z]*\)".*/\1/p')
if [ -z "$MODE" ]; then echo "FAIL: API not reachable at $API"; exit 1; fi

echo "== T1: Redis outage, API in $MODE mode =="

sql "delete from notifications where symbol='$SYMBOL'" > /dev/null
sql "delete from outbox where alert_id in (select id from alerts where symbol='$SYMBOL')" > /dev/null
sql "delete from alerts where symbol='$SYMBOL'" > /dev/null
rcli "del" "alerts:hash:$SYMBOL" "alerts:zset:$SYMBOL:above" "alerts:zset:$SYMBOL:below" > /dev/null

echo "1. Redis up, first alert"
CODE=$(post_alert 11 190)
echo "   HTTP $CODE"
[ "$CODE" = "201" ] || { echo "FAIL: expected 201 with Redis up"; exit 1; }

echo "2. stopping Redis"
eval "$STOP_REDIS" > /dev/null 2>&1
sleep 2

echo "3. creating an alert while Redis is down"
CODE=$(post_alert 12 191)
echo "   HTTP $CODE"

if [ "$MODE" = "naive" ]; then
  if [ "$CODE" != "500" ]; then
    echo "   note: expected 500 in naive mode, got $CODE"
  fi
  ROWS_BEFORE=$(sql "select count(*) from alerts where symbol='$SYMBOL'")
  echo "   rows in Postgres while the client believes it failed: $ROWS_BEFORE"

  echo "4. bringing Redis back and retrying the same request (what a client does)"
  eval "$START_REDIS" > /dev/null 2>&1
  for _ in $(seq 1 30); do
    [ "$(rcli ping 2>/dev/null)" = "PONG" ] && break
    sleep 1
  done
  CODE=$(post_alert 12 191)
  echo "   retry HTTP $CODE"

  ROWS=$(sql "select count(*) from alerts where symbol='$SYMBOL' and target_price=191")
  echo "   rows for that one intent: $ROWS"
  if [ "$ROWS" -gt 1 ]; then
    echo "RESULT: FAILURE REPRODUCED - one user intent, $ROWS alert rows (duplicates)"
  else
    echo "RESULT: no duplicate"
  fi
  exit 0
fi

# outbox mode
[ "$CODE" = "201" ] || { echo "FAIL: expected 201 with Redis down in outbox mode, got $CODE"; exit 1; }
echo "   the request did not touch Redis, so it succeeded"

echo "4. bringing Redis back and letting the outbox worker run"
eval "$START_REDIS" > /dev/null 2>&1
for _ in $(seq 1 30); do
  [ "$(rcli ping 2>/dev/null)" = "PONG" ] && break
  sleep 1
done
eval "$WORKER_ONCE" > /dev/null 2>&1

PENDING=$(sql "select count(*) from outbox where processed_at is null")
ROWS=$(sql "select count(*) from alerts where symbol='$SYMBOL'")
echo "   alerts in Postgres: $ROWS, outbox rows still pending: $PENDING"

IN_CACHE=$(rcli "zcard" "alerts:zset:$SYMBOL:above")
echo "   alerts in the Redis sorted set: $IN_CACHE"

if [ "$PENDING" = "0" ] && [ "$ROWS" = "2" ] && [ "$IN_CACHE" = "2" ]; then
  echo "RESULT: PASS - both alerts stored once, both in Redis after the outage"
else
  echo "RESULT: FAIL - rows=$ROWS pending=$PENDING in_cache=$IN_CACHE"
  exit 1
fi

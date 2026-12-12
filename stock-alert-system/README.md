# Real-Time Stock Price Alert System

A user says "notify me when AAPL reaches $190". This system stores that alert,
watches a stream of price updates, and sends one notification the moment the
price crosses the target. It is built to the project brief (5,000 symbols,
5 million users, prices about once per second per symbol, alert delivered in
under a second).

Stack: Laravel API, Postgres, Redis, two Node services (simulator and engine),
docker compose, a k6 load test.

The interesting part of the project is not the happy path. It is three failures
that this design has by default, each reproduced on purpose and then fixed:
Redis going down, load making the engine fall behind, and duplicate price events.
All three are measured below with numbers from a real run.

---

## 1. The parts

| Component | What it does | Code |
| --- | --- | --- |
| API | Accepts alerts, stores them, serves health and read endpoints | `api/` (Laravel) |
| Outbox worker | Copies waiting alert writes from Postgres into Redis | `api/app/Console/Commands/WorkOutbox.php` |
| Warm-up job | Loads all active alerts from Postgres into Redis after a restart | `api/app/Console/Commands/WarmupAlerts.php` |
| Simulator | Makes up prices and pushes them into a Redis Stream | `engine/src/simulator.js` |
| Engine | Reads prices, finds the alerts they cross, sends the notification | `engine/src/engine.js` |
| Postgres | The durable record: `alerts`, `outbox`, `notifications` | `api/database/migrations/` |
| Redis | The fast layer: the price stream and the active alerts | keys below |

Redis keys, built by `api/app/Services/AlertCache.php` and `engine/src/keys.js`:

```
prices                          stream of price updates
alerts:zset:{SYMBOL}:above      sorted set, score = target price (the fix)
alerts:zset:{SYMBOL}:below      same, for "notify me when it drops"
alerts:hash:{SYMBOL}            one hash with every alert of that symbol (the naive layout)
```

## 2. How they talk

![architecture](docs/architecture.svg)

One alert, end to end:

1. The client sends `POST /api/alerts`. The API validates it and writes the
   alert and an outbox row in **one Postgres transaction**, then answers `201`.
   Redis is not touched, so the answer does not depend on Redis being up.
2. The outbox worker picks up waiting rows with
   `SELECT ... FOR UPDATE SKIP LOCKED`, writes them into Redis, and marks them
   processed. If Redis is down it keeps retrying and the alert is not lost.
3. The simulator pushes prices into the `prices` stream with `XADD`, about
   2,000 per second across 5,000 symbols.
4. The engine reads that stream with `XREADGROUP` and, for each price, asks
   Redis which alerts it crosses. It reads the sorted set for that symbol and
   direction with `ZRANGEBYSCORE`, so it only sees the alerts the price reached,
   not all of them.
5. For each crossed alert the engine runs one statement that flips the alert to
   `triggered` **only if it was still active**, and inserts the notification.
   If the alert was already triggered, the update matches nothing, nothing is
   inserted, and the duplicate is ignored.
6. The engine logs one JSON line per notification. That is the mock sender.
   In production this line is where a push, SMS or email call goes.

A price that crosses nothing costs two Redis reads and no database work.

## 3. Run it

### With Docker

```bash
docker compose up --build
```

That starts Postgres, Redis, the API (which runs the migrations first), the
outbox worker, the engine and the simulator. The API is on
http://localhost:8000.

Open http://localhost:8000 for the local dashboard. Use it to create a test
alert and watch recent alerts, notifications, and API/database/Redis health.
The dashboard supports English and Arabic, remembers your language choice, and
switches to a right-to-left layout for Arabic. The default `SIM0000` alert is
configured to trigger on the next simulated price. The JSON endpoints remain
available under `/api`.

```bash
curl -X POST http://localhost:8000/api/alerts \
  -H 'Content-Type: application/json' -H 'Accept: application/json' \
  -d '{"user_id":7,"symbol":"AAPL","target_price":190,"direction":"above"}'

curl http://localhost:8000/api/health
docker compose logs -f engine
```

Watch the engine log: when a simulated price crosses your target you get a
`{"event":"notification", ...}` line with `latency_ms`.

### Without Docker

You need PHP 8.3 with `pdo_pgsql` and `redis`, Composer, Node 22, Postgres and
Redis running locally.

```bash
cd api && composer install && cp .env.example .env   # set DB_* and REDIS_* in .env
php artisan key:generate
php artisan migrate
php -S 0.0.0.0:8000 -t public public/index.php        # terminal 1
php artisan outbox:work                               # terminal 2
cd ../engine && npm install
node src/simulator.js --symbols=5000 --rate=2000      # terminal 3
node src/engine.js                                    # terminal 4
```

Two knobs control which version of the system you are running:

| Env var | Values | Meaning |
| --- | --- | --- |
| `ALERT_MODE` | `outbox` (default), `naive` | how the API gets an alert into Redis (T1) |
| `ALERT_STORE` | `zset` (default), `hash` | the Redis layout the engine reads (T2) |

Both are read by the API and the engine, so they must match. `naive` + `hash`
is the broken version; `outbox` + `zset` is the fixed one.

### API

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/api/alerts` | create an alert: `user_id`, `symbol`, `target_price`, `direction` (`above`/`below`) |
| GET | `/api/alerts?symbol=AAPL&status=active&limit=50` | list alerts |
| GET | `/api/alerts/{id}` | one alert |
| GET | `/api/notifications?user_id=7` | what has been sent |
| GET | `/api/health` | can the API reach Postgres and Redis, and what mode is it in |

## 4. The three failures, and the fixes

Each one is reproduced first, then fixed. The scripts are in `scripts/`.

### T1: Redis goes down, the client retries, you get two alerts

**Naive version.** The API inserts the alert, then writes Redis inside the same
request. Redis and Postgres cannot share a transaction, so if Redis is down the
row is already committed when the request fails.

```bash
ALERT_MODE=naive docker compose up -d api
./scripts/t1-redis-outage.sh
```

Measured result:

```
3. creating an alert while Redis is down
   HTTP 500
   rows in Postgres while the client believes it failed: 2
4. bringing Redis back and retrying the same request
   retry HTTP 201
   rows for that one intent: 2
RESULT: FAILURE REPRODUCED - one user intent, 2 alert rows (duplicates)
```

**Fix: the transactional outbox.** One transaction writes the alert and an
`outbox` row. A worker copies outbox rows into Redis with
`FOR UPDATE SKIP LOCKED`, retrying until Redis accepts them. Re-delivering a row
is harmless because the Redis write is the same `ZADD` twice.

```bash
ALERT_MODE=outbox docker compose up -d api
./scripts/t1-redis-outage.sh
```

Measured result:

```
3. creating an alert while Redis is down
   HTTP 201
4. bringing Redis back and letting the outbox worker run
   alerts in Postgres: 2, outbox rows still pending: 0
   alerts in the Redis sorted set: 2
RESULT: PASS - both alerts stored once, both in Redis after the outage
```

### T2: load makes the engine fall behind

**Naive version.** One Redis Hash per symbol holds all its alerts. Every price
reads the whole hash and compares every alert in it.

**Fix.** One sorted set per symbol and direction, with the score equal to the
target price. An "above" alert that the price has reached is exactly the set of
members with score `<= price`, which is one `ZRANGEBYSCORE -inf price` call. A
"below" alert is `ZRANGEBYSCORE price +inf`. Triggered members are removed with
`ZREM`.

Both versions run on the same data: 100,000 alerts on one symbol.

```bash
./scripts/t2-load.sh
```

Measured on this machine (see section 5 for the hardware):

| | hash (naive) | zset (fix) | zset (fix) |
| --- | --- | --- | --- |
| alerts on the symbol | 100,000 | 100,000 | 100,000 |
| prices published in 10 s | 594 | 597 | 19,900 |
| prices processed | 79 | 597 | 19,900 |
| processing rate | **7.8 /s** | 59 /s | **1,968 /s** |
| backlog when the stream stops | 515 | 0 | 0 |
| how far behind | **10.3 s** | 0 s | 0 s |
| engine CPU | **80%** of a core | 2% | 9% |
| comparisons per price | **99,990** | 0.04 | 0.002 |
| notification latency p50 / p95 / p99 | 1979 / 1985 / 1985 ms | 7 / 11 / 15 ms | 18 / 28 / 30 ms |

The naive version cannot even hold 50 prices per second on one symbol, and every
price costs it 100,000 comparisons. The fixed version does the same work 250
times faster at 1,968 prices per second with a ninth of the CPU, and the delay
between the price arriving and the notification being written is tens of
milliseconds.

### T3: duplicate price events

The stream gives at-least-once delivery, so the same trigger can arrive twice.
The engine marks an alert triggered only with a conditional update:

```sql
update alerts set status = 'triggered', triggered_at = now()
 where id = $1 and status = 'active'
```

A duplicate finds the status already `triggered`, matches zero rows, and inserts
nothing. The `notifications` table also has a unique index on `alert_id` as a
second guard.

```bash
node scripts/t3-duplicate-replay.mjs
```

Measured result:

```
2. publishing the same crossing price 10 times
   notifications for alert #600008: 1
3. replaying after the alert was put back in the cache
   notifications for alert #600008: 1
   duplicates ignored by the engine: 2
   alert status in Postgres: triggered
RESULT: PASS - 10 replays and a stale cache entry produced exactly one notification
```

Step 3 is the case that matters: the engine triggered the alert, wrote the
notification, and died before removing it from Redis. The alert is still in the
cache, the price arrives again, and only the conditional update stops a second
notification.

## 5. The numbers, and where they came from

Everything in the tables above was measured by running the code in this repo.
The machine: 1 vCPU, 2 GB RAM, Ubuntu 22.04. PHP 8.3.37, Laravel 13.46.0,
Postgres 19.0, Redis 6.0.16, Node 22.23.5. Postgres, Redis, the API, the engine
and the simulator all shared that single core, so these numbers are pessimistic
compared with a real deployment.

Target-scale run, 100,000 alerts spread over the 5,000 simulated symbols, prices
at 2,000 per second for 15 seconds:

| | measured |
| --- | --- |
| prices published | 29,900 (1,993 /s) |
| prices processed | 29,900, nothing left over |
| engine CPU | 15% of one core |
| notifications sent | 5,000 |
| latency p50 / p95 / p99 | 698 / 912 / 934 ms |

That is inside the one second target with room to spare, and the cost is the
Postgres write per notification, not the matching: with no alerts crossed the
engine sits at a few percent CPU. Batching the notification inserts is the
obvious next step if a symbol ever crosses thousands of alerts at once.

Warm-up after a Redis restart: 199,961 active alerts loaded from Postgres into
Redis in 3.6 s by `php artisan alerts:warmup`.

The brief quotes 18 s of delay and 99% engine busy before the fix, and 31 ms and
50% after. Those are the reference numbers from the task description. They were
not reproduced here; the numbers above are what this machine produced, on a
smaller box.

To reproduce any row, run the command in its section. `loadtest/bench-engine.mjs`
prints the JSON it measured, and `redis-cli hgetall engine:stats` shows the live
counters at any time.

## 6. What was actually run, and what was not

Run and verified end to end on this machine:

- Laravel API on PHP 8.3 with Postgres 19 and Redis 6.0.16: migrations, alert
  creation in both modes, outbox worker, warm-up command, health endpoint.
- The engine against real Redis and real Postgres: matching, triggering,
  notification insert, idempotent replay, cache removal.
- The simulator at 2,000 prices per second across 5,000 symbols.
- All three acceptance tests (T1 naive and fixed, T2 both layouts, T3), and the
  target-scale run in section 5.

Not run here:

- **docker compose.** Docker is not available in this environment, so the
  compose file and the two Dockerfiles are written but unexecuted. The commands
  in section 3 under "Without Docker" are the ones that were actually run.
- **k6.** Not installed. `loadtest/k6-alerts.js` is written and takes `RATE`,
  `DURATION` and `BASE_URL`, but no k6 result appears in this README. The engine
  numbers come from `loadtest/bench-engine.mjs`, a Node script, instead.
- **API throughput under concurrent load.** The API was served by PHP's built-in
  server, which handles one request at a time, so a request-per-second number
  from it would measure the dev server and not the API. Use the k6 script
  against a php-fpm setup for that number.
- **Kafka.** Not implemented. See section 8.

## 7. Tests

`scripts/` holds the acceptance tests. They drive the running system the same
way a client would, and they print PASS or FAIL.

| Script | Checks |
| --- | --- |
| `scripts/t1-redis-outage.sh` | an alert survives Redis being stopped, no duplicate on retry |
| `scripts/t2-load.sh` | the same load against both Redis layouts |
| `scripts/t3-duplicate-replay.mjs` | 10 replays and a stale cache entry produce one notification |
| `scripts/seed-load-test.sql` | 100,000 alerts across the 5,000 simulated symbols |

The test scripts need the two helper dependencies at the repo root:

```bash
npm install
```

The shell scripts default to `docker compose` commands. When the services are
started by hand, override `PSQL_CMD`, `REDIS_CLI_CMD`, `STOP_REDIS`,
`START_REDIS` and `WORKER_ONCE`. The Node scripts read `REDIS_URL`,
`DATABASE_URL`, `API` and `PHP_CMD`.

## 8. Kafka (the bonus, not done)

Kafka would replace two pieces without changing the rest:

- The `prices` stream becomes a topic with about 12 partitions, keyed by symbol
  so one symbol always lands on one partition and stays ordered. The engine
  becomes a consumer group and gains partitions as you add instances.
- The engine publishes to `alerts.triggered` instead of notifying directly, and
  a notification service consumes it, which separates matching from delivery.

The outbox table maps straight onto this: the worker publishes to
`alerts.created` instead of writing Redis, or Debezium streams the outbox table
into Kafka. The idempotent update from T3 is what makes at-least-once safe, and
it would still be doing the work.

It is not here because the brief makes it a bonus, and because the core system
had to be measured first. Adding Kafka without the measurements above would have
been decoration.

## 9. Files

```
api/                 Laravel API
  app/Http/Controllers/AlertController.php   POST /api/alerts, the two write paths
  app/Services/AlertCache.php                the only place that knows the Redis layout
  app/Console/Commands/WorkOutbox.php        outbox to Redis
  app/Console/Commands/WarmupAlerts.php      Postgres to Redis after a restart
  database/migrations/                       alerts, outbox, notifications
  config/alerts.php                          ALERT_MODE and ALERT_STORE
engine/
  src/engine.js                              price stream to notification
  src/simulator.js                           fake market data
  src/keys.js                                Redis key names, shared with the API
  src/config.js                              every environment variable
loadtest/
  bench-engine.mjs                           the T2 measurement
  k6-alerts.js                               k6 script for the intake path
scripts/
  t1-redis-outage.sh  t2-load.sh  t3-duplicate-replay.mjs  seed-load-test.sql
docs/architecture.svg                        the diagram above
docker-compose.yml                           Postgres, Redis, API, worker, engine, simulator
```

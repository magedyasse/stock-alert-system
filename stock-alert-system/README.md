# Real-Time Stock Price Alert System

Create a price alert such as “notify me when AAPL rises above $190.” The system
stores it durably, watches a continuous price stream, finds alerts crossed by
each price, and records one notification per alert.

The project demonstrates how to make that flow reliable and efficient:
PostgreSQL is the source of truth, Redis handles fast price and alert lookups,
and a transactional outbox bridges durable writes to the matching engine. An
optional Kafka profile demonstrates a partitioned event-driven variant.

> **Presentation summary:** A Laravel API accepts alerts. A background worker
> safely copies them from PostgreSQL into Redis. A Node.js simulator publishes
> market prices, and a Node.js matching engine checks only the relevant Redis
> sorted sets. When an alert crosses its target, a conditional database update
> and a unique notification key prevent duplicate notifications.

The numbers in the benchmark section are measured results from a documented
test environment; targets such as 5,000 symbols and 5 million users are design
goals, not guarantees of production capacity.

### A short project walkthrough

1. **The API accepts an alert** and writes it with an outbox event in one
   PostgreSQL transaction.
2. **The worker updates the Redis alert index** without making alert creation
   depend on Redis availability.
3. **The simulator publishes prices** into a stream; the engine compares each
   price against only the matching symbol's crossed targets.
4. **The database claims the alert once** and records its notification. The
   dashboard and logs make the flow observable.

The key design point is that PostgreSQL is durable state, Redis is the fast
matching index, and the outbox plus idempotent writes keep those responsibilities
separate.

## System architecture

The default profile uses Redis Streams for prices and Redis sorted sets for
active alerts. The dashboard reads current health and metrics from the API.

```mermaid
flowchart LR
    User["User / API client"] -->|"create alert"| API["Laravel API"]
    Browser["English / Arabic dashboard"] -->|"poll health and metrics"| API
    API -->|"one transaction: alert + outbox"| DB[("PostgreSQL<br/>alerts · outbox · notifications")]
    DB -->|"pending alert events"| Worker["Outbox worker"]
    Worker -->|"idempotent ZADD"| Cache[("Redis alert cache<br/>sorted sets by symbol + direction")]

    Sim["Node.js price simulator"] -->|"XADD price events"| Stream[("Redis Stream<br/>prices")]
    Stream -->|"XREADGROUP"| Engine["Node.js matching engine"]
    Cache -->|"ZRANGEBYSCORE: crossed alerts"| Engine
    Engine -->|"conditional trigger + notification insert"| DB
    Engine -->|"notification JSON log"| Logs["Console / container logs"]

    API -.->|"health probes and dashboard metrics"| DB
    API -.->|"health probes and telemetry"| Cache
```

### One alert, end to end

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant API as Laravel API
    participant DB as PostgreSQL
    participant Worker as Outbox worker
    participant Redis as Redis
    participant Sim as Price simulator
    participant Engine as Matching engine

    Client->>API: POST /api/alerts
    API->>DB: BEGIN: insert alert and outbox row
    DB-->>API: COMMIT
    API-->>Client: 201 Created
    Worker->>DB: Claim pending rows (FOR UPDATE SKIP LOCKED)
    Worker->>Redis: Add alert to symbol/direction sorted set
    Worker->>DB: Mark outbox row processed
    Sim->>Redis: XADD price to prices stream
    Engine->>Redis: XREADGROUP price event
    Engine->>Redis: Find only targets crossed by this price
    alt An alert was crossed
        Engine->>DB: Atomically mark active alert triggered
        Engine->>DB: Insert notification (unique alert_id)
        Engine->>Redis: Remove triggered alert; acknowledge price
        Note right of Engine: Emit notification JSON event to application logs
    else No alert was crossed
        Engine->>Redis: Acknowledge price; no database write
    end
```

### Main components

| Component | Responsibility | Source |
| --- | --- | --- |
| API and dashboard | Create/list alerts, expose health and live dashboard data | `api/app/Http/Controllers/`, `api/public/dashboard.html` |
| PostgreSQL | Durable alert, outbox, and notification records | `api/database/migrations/` |
| Outbox worker | Reliably projects committed alerts into Redis | `api/app/Console/Commands/WorkOutbox.php` |
| Warm-up command | Rebuilds the active-alert cache from PostgreSQL | `api/app/Console/Commands/WarmupAlerts.php` |
| Redis | Price stream, alert index, and operational telemetry | `api/app/Services/AlertCache.php`, `engine/src/keys.js` |
| Price simulator | Generates market-like prices for test symbols | `engine/src/simulator.js` |
| Matching engine | Consumes prices, matches alerts, records notifications | `engine/src/engine.js` |
| Optional Kafka services | Kafka transport, consumers, retries, and dead-letter topic | `engine/src/kafka-*.js` |

### Redis data layout

The default `zset` layout indexes alert targets by symbol and direction:

```text
prices                          Redis Stream of price updates
alerts:zset:{SYMBOL}:above      Sorted set; score = target price
alerts:zset:{SYMBOL}:below      Sorted set; score = target price
alerts:hash:{SYMBOL}            Naive alternative; all alerts for a symbol
```

For an “above” alert, a price of `$190` only needs targets at or below `$190`;
for a “below” alert, it needs targets at or above the price. Sorted-set range
queries return those candidates without scanning every alert for the symbol.
The hash layout is kept as the intentionally slower comparison in the load
test.

### How reliability works

- **Alert creation:** alert and outbox row commit together in PostgreSQL. The
  API does not need Redis to respond successfully.
- **Cache delivery:** workers claim rows with `FOR UPDATE SKIP LOCKED`, then
  mark each row processed only after the cache write succeeds. Failed work is
  retried.
- **Price processing:** Redis Streams provide consumer-group processing. An
  alert is triggered only if its database status is still `active`; the
  notifications table also has a unique constraint on `alert_id`.
- **Redis recovery:** `php artisan alerts:warmup` repopulates active alerts
  from PostgreSQL after the cache is lost or flushed.
- **Notification delivery:** this demo records a notification and emits a JSON
  log event; it does not send real email, SMS, or push notifications.

## Run and demo

### With Docker

```bash
docker compose up --build -d
```

That starts Postgres, Redis, the API (which runs the migrations first), the
outbox worker, the engine and the simulator. The API and dashboard are at
http://localhost:8000. Compose uses PHP 8.3 and Node 22 in its application
containers; no local PHP installation is needed.

Open http://localhost:8000 to present or test the dashboard. It supports
English and Arabic, remembers the selected language, and switches to
right-to-left layout for Arabic. Create a test alert for `SIM0000`, direction
`above`, target `$0.01`; the simulator should cross that target and the
notification should appear in the dashboard and engine logs. The JSON endpoints
remain available under `/api`.

```bash
curl -X POST http://localhost:8000/api/alerts \
  -H 'Content-Type: application/json' -H 'Accept: application/json' \
  -d '{"user_id":7,"symbol":"AAPL","target_price":190,"direction":"above"}'

curl http://localhost:8000/api/health
curl http://localhost:8000/api/dashboard
docker compose logs -f engine
```

When an alert is crossed, the engine logs a JSON event with `alert_id`,
`symbol`, `price`, and `latency_ms`. This is a demo notification record/log,
not an external push, email, or SMS delivery.

To stop the default stack:

```bash
docker compose down
```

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
| `STREAM_DRIVER` | `redis` (default), `kafka` | price transport and matching engine |
| `OUTBOX_TRANSPORT` | `redis` (default), `kafka` | how alert outbox events are forwarded |

`ALERT_MODE` is an API setting. `ALERT_STORE` must match between the API and
engine. `naive` + `hash` enables the intentionally broken comparison paths;
`outbox` + `zset` is the default Redis design.

### API

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/api/alerts` | create an alert: `user_id`, `symbol`, `target_price`, `direction` (`above`/`below`) |
| GET | `/api/alerts?symbol=AAPL&status=active&limit=50` | list alerts |
| GET | `/api/alerts/{id}` | one alert |
| GET | `/api/notifications?user_id=7` | what has been sent |
| GET | `/api/health` | can the API reach Postgres and Redis, and what mode is it in |
| GET | `/api/dashboard` | service health, system metrics, charts, alerts, and notifications |

## Reliability problems this project addresses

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

Measured on this machine (see “Benchmarks and what they mean” for the hardware):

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

## Benchmarks and what they mean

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

## Verification status

The default Docker profile was built and started during the latest dashboard
work. The API health endpoint returned HTTP 200 with Postgres and Redis
reachable, and `/api/dashboard` returned HTTP 200. These checks verify the
default stack is reachable; they are not a rerun of the acceptance tests or
the historical benchmark runs below.

The benchmark tables above contain results recorded from the Linux environment
described in the benchmark section. They are useful as reproducible project
evidence, but are not results from the current Windows Docker run.

Not verified in the latest run:

- **k6 API load test.** `loadtest/k6-alerts.js` accepts `RATE`, `DURATION` and
  `BASE_URL`; no k6 run result is recorded here. The matching-engine benchmark
  uses `loadtest/bench-engine.mjs` instead.
- **API throughput under concurrent load.** The API was served by PHP's built-in
  server in the recorded benchmark, so its request rate was not used as a
  production throughput claim. Use the k6 script against a production-like
  PHP server to measure API intake.
- **Optional Kafka profile.** Kafka services and code are included, but the
  latest default-profile smoke test did not start or validate Kafka.

## Tests and verification commands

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

## Optional Kafka profile

The optional Kafka profile is implemented in Compose and the Node services.
Enable it by selecting Kafka for both the price stream and outbox transport,
then starting the `kafka` profile:

```bash
STREAM_DRIVER=kafka OUTBOX_TRANSPORT=kafka docker compose --profile kafka up --build
```

In PowerShell:

```powershell
$env:STREAM_DRIVER = 'kafka'
$env:OUTBOX_TRANSPORT = 'kafka'
docker compose --profile kafka up --build
```

The Kafka variant keeps PostgreSQL as the source of truth. The outbox bridge
publishes `alerts.created`; the cache consumer builds the Redis alert index.
Prices are keyed by symbol in the `prices` topic, and the Kafka engine consumer
group matches them against that index. Triggered events are written to a
second durable outbox and published to `alerts.triggered`; the notification
consumer records them in PostgreSQL. Failed processing can be retried and
sent to `alerts.dlq`.

```mermaid
flowchart LR
    API["Laravel API"] --> DB[("PostgreSQL<br/>outbox + trigger_outbox")]
    DB --> Bridge["Kafka outbox bridge"]
    Bridge --> Created[("Kafka topic<br/>alerts.created")]
    Created --> CacheConsumer["Alert-cache consumer"]
    CacheConsumer --> Redis[("Redis alert index")]

    Simulator["Price simulator"] --> Prices[("Kafka topic<br/>prices · key = symbol")]
    Prices --> Engine["Kafka matching engine"]
    Redis --> Engine
    Engine --> DB
    DB --> Publisher["Trigger outbox publisher"]
    Publisher --> Triggered[("Kafka topic<br/>alerts.triggered")]
    Triggered --> Notifications["Notification consumer"]
    Notifications --> DB
    Notifications -.-> DLQ[("alerts.dlq")]
```

Kafka services are opt-in so the default Redis-only stack stays small. The
Kafka profile uses a single broker with 12 partitions for local demonstration;
that configuration is not a production availability topology.

## Repository map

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
docs/architecture.svg                        static architecture diagram
docker-compose.yml                           Postgres, Redis, API, worker, engine, simulator
```

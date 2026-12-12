#!/usr/bin/env node
/**
 * Engine benchmark (T2).
 *
 * Seeds N alerts on ONE symbol, warms them into Redis, starts the engine and a
 * single-symbol price simulator, then reports what actually happened:
 *
 *   - prices published vs prices processed  -> is the engine keeping up?
 *   - backlog in seconds                    -> how far behind it fell
 *   - engine CPU %                          -> is it saturated?
 *   - comparisons per price                 -> how much work each price costs
 *   - notification latency percentiles      -> price arrival to notification sent
 *
 * Usage:
 *   node loadtest/bench-engine.mjs --store=hash --alerts=100000 --rate=50 --seconds=10
 *   node loadtest/bench-engine.mjs --store=zset --alerts=100000 --rate=2000 --seconds=10
 */
import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import Redis from 'ioredis';
import pg from 'pg';

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, '..');
const engineDir = path.join(root, 'engine');
const apiDir = path.join(root, 'api');

const args = Object.fromEntries(
  process.argv.slice(2).map((a) => {
    const [k, v = 'true'] = a.replace(/^--/, '').split('=');
    return [k, v];
  })
);

const opts = {
  store: args.store || 'zset',
  symbol: args.symbol || 'LOADTEST',
  alerts: Number(args.alerts || 100000),
  rate: Number(args.rate || 50),
  seconds: Number(args.seconds || 10),
  spread: Number(args.spread || 10),
  price: Number(args.price || 100),
  vol: Number(args.vol || 0.00002),
  drift: Number(args.drift || 0.000001),
  settle: Number(args.settle || 20),
};

const redisUrl = process.env.REDIS_URL || 'redis://127.0.0.1:6379';
const databaseUrl =
  process.env.DATABASE_URL || 'postgres://postgres:postgres@127.0.0.1:5432/alerts';
const phpWarmup = process.env.PHP_CMD || 'php artisan alerts:warmup';

const redis = new Redis(redisUrl);
const db = new pg.Pool({ connectionString: databaseUrl, max: 4 });

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function cpuTicks(pid) {
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, 'utf8');
    const parts = stat.slice(stat.lastIndexOf(')') + 2).split(' ');
    return Number(parts[11]) + Number(parts[12]);
  } catch {
    return null;
  }
}

function run(cmd, cmdArgs, options) {
  return new Promise((resolve, reject) => {
    const child = spawn(cmd, cmdArgs, options);
    let out = '';
    child.stdout.on('data', (d) => (out += d));
    child.stderr.on('data', (d) => (out += d));
    child.on('error', reject);
    child.on('exit', (code) => resolve({ code, out }));
  });
}

async function cleanup(symbol) {
  await db.query(
    'delete from notifications where symbol = $1',
    [symbol]
  );
  await db.query(
    'delete from outbox where alert_id in (select id from alerts where symbol = $1)',
    [symbol]
  );
  await db.query('delete from alerts where symbol = $1', [symbol]);

  const keys = [
    `alerts:hash:${symbol}`,
    `alerts:zset:${symbol}:above`,
    `alerts:zset:${symbol}:below`,
  ];
  await redis.del(...keys);
  await redis.del('prices');
  await redis.del('engine:stats');
}

async function seed(symbol, count) {
  const batch = 5000;
  const targets = [];
  for (let i = 0; i < count; i += 1) {
    // Spread the targets evenly over [price, price + spread], all "above".
    targets.push(opts.price + (i / count) * opts.spread);
  }

  for (let start = 0; start < count; start += batch) {
    const rows = [];
    const values = [];
    let p = 1;
    for (let i = start; i < Math.min(start + batch, count); i += 1) {
      rows.push(`($${p++}, $${p++}, $${p++}, 'above', 'active')`);
      values.push(1 + (i % 5000000), symbol, targets[i].toFixed(4));
    }
    await db.query(
      `insert into alerts (user_id, symbol, target_price, direction, status) values ${rows.join(',')}`,
      values
    );
  }
}

async function readStats() {
  const raw = await redis.hgetall('engine:stats');
  return {
    prices: Number(raw.prices || 0),
    comparisons: Number(raw.comparisons || 0),
    notifications: Number(raw.notifications || 0),
    duplicates: Number(raw.duplicates || 0),
  };
}

async function latency(symbol, since) {
  const { rows } = await db.query(
    `select count(*)::int as total,
            percentile_cont(0.5) within group (order by latency_ms) as p50,
            percentile_cont(0.95) within group (order by latency_ms) as p95,
            percentile_cont(0.99) within group (order by latency_ms) as p99,
            max(latency_ms)::int as max
       from notifications
      where symbol = $1 and created_at >= $2`,
    [symbol, since]
  );
  const r = rows[0];
  return {
    notifications: r.total,
    p50_ms: r.p50 === null ? null : Math.round(Number(r.p50)),
    p95_ms: r.p95 === null ? null : Math.round(Number(r.p95)),
    p99_ms: r.p99 === null ? null : Math.round(Number(r.p99)),
    max_ms: r.max,
  };
}

async function main() {
  const startedAt = new Date();
  console.log(
    `# seeding ${opts.alerts} alerts on ${opts.symbol} (store=${opts.store}, rate=${opts.rate}/s, ${opts.seconds}s)`
  );

  await cleanup(opts.symbol);
  await seed(opts.symbol, opts.alerts);

  const warm = await run('sh', ['-c', phpWarmup], {
    cwd: apiDir,
    env: { ...process.env, ALERT_STORE: opts.store },
  });
  if (warm.code !== 0) {
    console.error(warm.out);
    throw new Error('warm-up failed');
  }
  console.log(`# ${warm.out.trim().split('\n').pop()}`);

  const engine = spawn('node', ['src/engine.js'], {
    cwd: engineDir,
    env: {
      ...process.env,
      ALERT_STORE: opts.store,
      CONSUMER_NAME: `bench-${Date.now()}`,
      REDIS_URL: redisUrl,
      DATABASE_URL: databaseUrl,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  let engineLog = '';
  engine.stdout.on('data', (d) => (engineLog += d));
  engine.stderr.on('data', (d) => (engineLog += d));

  const readyBy = Date.now() + 20000;
  while (!engineLog.includes('engine_ready')) {
    if (Date.now() > readyBy) throw new Error('engine did not start');
    await sleep(100);
  }

  await sleep(1200); // let the first stats write land
  const before = await readStats();
  const cpuBefore = cpuTicks(engine.pid);
  const wallStart = Date.now();

  const simulator = spawn(
    'node',
    [
      'src/simulator.js',
      `--symbol=${opts.symbol}`,
      `--rate=${opts.rate}`,
      `--price=${opts.price}`,
      `--vol=${opts.vol}`,
      `--drift=${opts.drift}`,
      `--duration=${opts.seconds}`,
      `--stream=prices`,
    ],
    { cwd: engineDir, env: { ...process.env, REDIS_URL: redisUrl }, stdio: ['ignore', 'pipe', 'pipe'] }
  );

  let simLog = '';
  simulator.stdout.on('data', (d) => (simLog += d));
  simulator.stderr.on('data', (d) => (simLog += d));

  await new Promise((resolve) => simulator.on('exit', resolve));

  const published =
    Number((simLog.match(/"published":(\d+)/) || [])[1]) || 0;

  const during = await readStats();
  const wallEnd = Date.now();
  const cpuAfter = cpuTicks(engine.pid);
  const wallSeconds = (wallEnd - wallStart) / 1000;
  const cpuPercent =
    cpuBefore !== null && cpuAfter !== null
      ? Math.round((((cpuAfter - cpuBefore) / 100) / wallSeconds) * 100)
      : null;

  // Does it catch up after the price stream stops?
  const drainStart = Date.now();
  let drained = false;
  let after = during;
  while (Date.now() - drainStart < opts.settle * 1000) {
    after = await readStats();
    if (after.prices >= published) {
      drained = true;
      break;
    }
    await sleep(500);
  }
  const drainSeconds = (Date.now() - drainStart) / 1000;

  const processed = after.prices - before.prices;
  const backlog = published - processed;
  const comparisons = after.comparisons - before.comparisons;

  const result = {
    store: opts.store,
    alerts_on_symbol: opts.alerts,
    price_rate_target: opts.rate,
    window_seconds: Number(wallSeconds.toFixed(1)),
    prices_published: published,
    prices_processed: processed,
    processing_rate: Number((processed / wallSeconds).toFixed(1)),
    backlog: backlog,
    lag_seconds: Number((backlog / opts.rate).toFixed(1)),
    drained: drained,
    drain_seconds: drained ? Number(drainSeconds.toFixed(1)) : null,
    engine_cpu_percent: cpuPercent,
    comparisons: comparisons,
    comparisons_per_price:
      processed > 0 ? Number((comparisons / processed).toFixed(1)) : null,
    notifications: after.notifications - before.notifications,
    duplicates_ignored: after.duplicates - before.duplicates,
    latency: await latency(opts.symbol, startedAt),
  };

  engine.kill('SIGTERM');
  await new Promise((resolve) => engine.on('exit', resolve));

  console.log(JSON.stringify(result, null, 2));
}

main()
  .then(async () => {
    await redis.quit();
    await db.end();
  })
  .catch(async (err) => {
    console.error(err);
    await redis.quit();
    await db.end();
    process.exit(1);
  });

#!/usr/bin/env node
/**
 * T3 acceptance test: the same trigger event replayed 10 times produces
 * exactly one notification.
 *
 * Part 1 sends one crossing price ten times through the real stream and engine.
 * Part 2 puts the already-triggered alert back in the cache (what happens when
 * the engine dies after the database update but before it removes the alert
 * from Redis) and sends the price again. The conditional UPDATE is what stops
 * the second notification there.
 */
import { spawn } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import Redis from 'ioredis';
import pg from 'pg';

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, '..');
const engineDir = path.join(root, 'engine');
const apiDir = path.join(root, 'api');

const API = process.env.API || 'http://localhost:8000';
const redisUrl = process.env.REDIS_URL || 'redis://127.0.0.1:6379';
const databaseUrl =
  process.env.DATABASE_URL || 'postgres://postgres:postgres@127.0.0.1:5432/alerts';
const phpWarmup = process.env.PHP_CMD || 'php artisan alerts:warmup';
const SYMBOL = 'T3TEST';

const redis = new Redis(redisUrl);
const db = new pg.Pool({ connectionString: databaseUrl, max: 4 });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function post(pathname, body) {
  const res = await fetch(`${API}${pathname}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
    body: JSON.stringify(body),
  });
  return { status: res.status, body: await res.json() };
}

async function notificationCount(alertId) {
  const { rows } = await db.query(
    'select count(*)::int as n from notifications where alert_id = $1',
    [alertId]
  );
  return rows[0].n;
}

async function main() {
  console.log('== T3: duplicate events, one notification ==');

  await db.query('delete from notifications where symbol = $1', [SYMBOL]);
  await db.query(
    'delete from outbox where alert_id in (select id from alerts where symbol = $1)',
    [SYMBOL]
  );
  await db.query('delete from alerts where symbol = $1', [SYMBOL]);
  await redis.del(`alerts:zset:${SYMBOL}:above`, `alerts:hash:${SYMBOL}`);
  await redis.del('engine:stats');

  const created = await post('/api/alerts', {
    user_id: 42,
    symbol: SYMBOL,
    target_price: 100,
    direction: 'above',
  });
  if (created.status !== 201) {
    throw new Error(`could not create the alert: HTTP ${created.status}`);
  }
  const alertId = created.body.id;
  console.log(`1. alert #${alertId} created (HTTP 201)`);

  // Get it into Redis through the normal warm-up command.
  const warm = spawn('sh', ['-c', phpWarmup], {
    cwd: apiDir,
    env: { ...process.env, ALERT_STORE: 'zset' },
    stdio: 'inherit',
  });
  await new Promise((resolve) => warm.on('exit', resolve));

  const engine = spawn('node', ['src/engine.js'], {
    cwd: engineDir,
    env: {
      ...process.env,
      ALERT_STORE: 'zset',
      CONSUMER_NAME: `t3-${Date.now()}`,
      REDIS_URL: redisUrl,
      DATABASE_URL: databaseUrl,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let log = '';
  engine.stdout.on('data', (d) => (log += d));
  engine.stderr.on('data', (d) => (log += d));

  const readyBy = Date.now() + 20000;
  while (!log.includes('engine_ready')) {
    if (Date.now() > readyBy) throw new Error('engine did not start');
    await sleep(100);
  }

  console.log('2. publishing the same crossing price 10 times');
  const ts = Date.now();
  for (let i = 0; i < 10; i += 1) {
    await redis.xadd('prices', '*', 'symbol', SYMBOL, 'price', '100.50', 'ts', String(ts));
  }
  await sleep(3000);

  const afterReplay = await notificationCount(alertId);
  console.log(`   notifications for alert #${alertId}: ${afterReplay}`);

  console.log('3. replaying after the alert was put back in the cache');
  const member = JSON.stringify({
    id: alertId,
    user_id: 42,
    symbol: SYMBOL,
    target_price: 100,
    direction: 'above',
  });
  await redis.zadd(`alerts:zset:${SYMBOL}:above`, 100, member);
  await redis.xadd('prices', '*', 'symbol', SYMBOL, 'price', '100.60', 'ts', String(Date.now()));
  await sleep(3000);

  const afterCrash = await notificationCount(alertId);
  const stats = await redis.hgetall('engine:stats');
  const status = await db.query('select status from alerts where id = $1', [alertId]);

  console.log(`   notifications for alert #${alertId}: ${afterCrash}`);
  console.log(`   duplicates ignored by the engine: ${stats.duplicates || 0}`);
  console.log(`   alert status in Postgres: ${status.rows[0].status}`);

  engine.kill('SIGTERM');
  await new Promise((resolve) => engine.on('exit', resolve));

  const pass =
    afterReplay === 1 &&
    afterCrash === 1 &&
    Number(stats.duplicates || 0) >= 1 &&
    status.rows[0].status === 'triggered';

  console.log(
    pass
      ? 'RESULT: PASS - 10 replays and a stale cache entry produced exactly one notification'
      : 'RESULT: FAIL'
  );

  await redis.quit();
  await db.end();
  process.exit(pass ? 0 : 1);
}

main().catch(async (err) => {
  console.error(err);
  await redis.quit();
  await db.end();
  process.exit(1);
});

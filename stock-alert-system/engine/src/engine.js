import Redis from 'ioredis';
import pg from 'pg';
import { config } from './config.js';
import { hashKey, zsetKey } from './keys.js';

// ---------------------------------------------------------------- connections
const redis = new Redis(config.redisUrl, { maxRetriesPerRequest: null });
const db = new pg.Pool({ connectionString: config.databaseUrl, max: 4 });

redis.on('error', (err) => console.error('redis error:', err.message));
db.on('error', (err) => console.error('postgres error:', err.message));

// ---------------------------------------------------------------- counters
// Written to one Redis hash every second so any process (the benchmark, a
// dashboard, you with redis-cli) can read how the engine is doing.
const stats = {
  prices: 0,
  comparisons: 0,
  notifications: 0,
  duplicates: 0,
  last_price_ts: 0,
  processing_ms_total: 0,
  failed: 0,
  started_at: Date.now(),
};

let running = true;

// ---------------------------------------------------------------- matching
/**
 * Return the alerts of this symbol that this price crosses.
 *
 * hash: read every alert of the symbol and compare each one. Correct, but the
 *       cost per price grows with the number of alerts on that symbol.
 * zset: ask Redis only for the alerts the price has reached. For an "above"
 *       alert that is every member with score <= price.
 */
// ---------------------------------------------------------------- triggering
/**
 * T3: the alert is only marked triggered if it was still active. A duplicate
 * event finds status = 'triggered', updates 0 rows, and stops here.
 */
async function fireBatch(hits) {
  const requested = hits.map(({ alert, price, priceTs }) => ({
    id: alert.id,
    price,
    latency_ms: Math.max(0, Date.now() - priceTs),
  }));
  const { rows } = await db.query(
    `with requested as (
       select id, price, latency_ms
         from jsonb_to_recordset($1::jsonb) as input(id bigint, price numeric, latency_ms integer)
     ),
     claimed as (
       update alerts a
          set status = 'triggered', triggered_at = now()
         from requested r
        where a.id = r.id and a.status = 'active'
        returning a.id, a.user_id, a.symbol, a.direction, a.target_price
     ),
     inserted as (
       insert into notifications
         (alert_id, user_id, symbol, direction, target_price, price, latency_ms)
       select c.id, c.user_id, c.symbol, c.direction, c.target_price, r.price, r.latency_ms
         from claimed c join requested r on r.id = c.id
       on conflict (alert_id) do nothing
       returning alert_id, user_id, symbol, direction, target_price, price, latency_ms
     )
     select * from inserted`,
    [JSON.stringify(requested)]
  );

  stats.notifications += rows.length;
  stats.duplicates += hits.length - rows.length;
  for (const notification of rows) {
    console.log(JSON.stringify({
      event: 'notification',
      alert_id: notification.alert_id,
      user_id: notification.user_id,
      symbol: notification.symbol,
      direction: notification.direction,
      target_price: Number(notification.target_price),
      price: Number(notification.price),
      latency_ms: notification.latency_ms,
    }));
  }
}

async function removeHits(hits) {
  const pipe = redis.pipeline();
  const groups = new Map();
  for (const { alert, member } of hits) {
    const type = config.store === 'hash' ? 'hash' : alert.direction;
    const key = type === 'hash'
      ? hashKey(config.prefix, alert.symbol)
      : zsetKey(config.prefix, alert.symbol, type);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(config.store === 'hash' ? String(alert.id) : member);
  }

  for (const [key, members] of groups) {
    if (config.store === 'hash') pipe.hdel(key, ...members);
    else pipe.zrem(key, ...members);
  }
  const results = await pipe.exec();
  const failure = results.find((result) => result[0]);
  if (failure) throw failure[0];
}

// ---------------------------------------------------------------- price loop
async function ensureGroup() {
  try {
    await redis.xgroup('CREATE', config.stream, config.group, '0', 'MKSTREAM');
  } catch (err) {
    if (!String(err.message).includes('BUSYGROUP')) throw err;
  }
}

async function handleMessages(messages) {
  const processingStartedAt = Date.now();
  const prices = [];
  const pipe = redis.pipeline();
  for (const [id, fields] of messages) {
    const message = {};
    for (let i = 0; i < fields.length; i += 2) message[fields[i]] = fields[i + 1];
    const price = Number(message.price);
    if (!message.symbol || !Number.isFinite(price)) continue;
    const priceTs = Number(message.ts) || Date.now();
    prices.push({ id, symbol: message.symbol, price, priceTs });

    if (config.store === 'hash') {
      pipe.hgetall(hashKey(config.prefix, message.symbol));
    } else {
      pipe.zrangebyscore(zsetKey(config.prefix, message.symbol, 'above'), '-inf', price);
      pipe.zrangebyscore(zsetKey(config.prefix, message.symbol, 'below'), price, '+inf');
    }
  }

  const lookups = await pipe.exec();
  const uniqueHits = new Map();
  let lookupIndex = 0;
  for (const item of prices) {
    let members;
    if (config.store === 'hash') {
      const [error, all] = lookups[lookupIndex++];
      if (error) throw error;
      const values = Object.values(all);
      stats.comparisons += values.length;
      members = values
        .map((member) => ({ member, alert: JSON.parse(member) }))
        .filter(({ alert }) => alert.direction === 'above'
          ? item.price >= alert.target_price
          : item.price <= alert.target_price);
    } else {
      const [aboveError, above] = lookups[lookupIndex++];
      const [belowError, below] = lookups[lookupIndex++];
      if (aboveError) throw aboveError;
      if (belowError) throw belowError;
      stats.comparisons += above.length + below.length;
      members = [...above, ...below].map((member) => ({ member, alert: JSON.parse(member) }));
    }

    for (const hit of members) {
      if (!uniqueHits.has(hit.alert.id)) uniqueHits.set(hit.alert.id, { ...hit, ...item });
    }
  }

  const hits = [...uniqueHits.values()];
  if (hits.length > 0) {
    await fireBatch(hits);
    await removeHits(hits);
  }
  stats.prices += prices.length;
  if (prices.length > 0) stats.last_price_ts = prices[prices.length - 1].priceTs;
  stats.processing_ms_total += Date.now() - processingStartedAt;
}

async function loop() {
  await ensureGroup();
  console.log(
    JSON.stringify({
      event: 'engine_ready',
      store: config.store,
      consumer: config.consumer,
      stream: config.stream,
    })
  );

  const statsTimer = setInterval(async () => {
    try {
      const sample = {
        store: config.store,
        consumer: config.consumer,
        prices: stats.prices,
        comparisons: stats.comparisons,
        notifications: stats.notifications,
        duplicates: stats.duplicates,
        last_price_ts: stats.last_price_ts,
        processing_ms_total: stats.processing_ms_total,
        failed: stats.failed,
        started_at: stats.started_at,
        updated_at: Date.now(),
      };
      await redis.hset(config.statsKey, sample);
      await redis.hset(`${config.statsKey}:${config.consumer}`, sample);
      await redis.sadd('engine:workers', config.consumer);
      await redis.lpush(`engine:history:${config.consumer}`, JSON.stringify({
        ts: Date.now(),
        prices: stats.prices,
        comparisons: stats.comparisons,
        notifications: stats.notifications,
        duplicates: stats.duplicates,
        failed: stats.failed,
        processing_ms_total: stats.processing_ms_total,
      }));
      await redis.ltrim(`engine:history:${config.consumer}`, 0, 359);
    } catch (err) {
      console.error('stats write failed:', err.message);
    }
  }, 1000);
  statsTimer.unref();

  while (running) {
    let batch;
    try {
      batch = await redis.xreadgroup(
        'GROUP',
        config.group,
        config.consumer,
        'COUNT',
        config.batch,
        'BLOCK',
        2000,
        'STREAMS',
        config.stream,
        '>'
      );
    } catch (err) {
      console.error('xreadgroup failed:', err.message);
      await new Promise((r) => setTimeout(r, 500));
      continue;
    }

    if (!batch || batch.length === 0) continue;

    const [, messages] = batch[0];
    try {
      await handleMessages(messages);
      await redis.xack(config.stream, config.group, ...messages.map(([id]) => id));
    } catch (err) {
      stats.failed += messages.length;
      console.error('message batch failed; leaving messages pending:', err.message);
    }
  }

  clearInterval(statsTimer);
  await redis.quit();
  await db.end();
  console.log(JSON.stringify({ event: 'engine_stopped' }));
}

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => {
    running = false;
  });
}

loop().catch((err) => {
  console.error(err);
  process.exit(1);
});

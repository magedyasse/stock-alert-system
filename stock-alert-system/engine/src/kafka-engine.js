import Redis from 'ioredis';
import pg from 'pg';
import { Kafka } from 'kafkajs';
import { config } from './config.js';
import { hashKey, zsetKey } from './keys.js';
import { waitForTopics } from './kafka-ready.js';

const redis = new Redis(config.redisUrl, { maxRetriesPerRequest: null });
const db = new pg.Pool({ connectionString: config.databaseUrl, max: 8 });
const kafka = new Kafka({ clientId: 'stock-alert-engine', brokers: config.kafkaBrokers });
const consumer = kafka.consumer({ groupId: config.group });
const producer = kafka.producer();
const topic = process.env.PRICE_TOPIC || 'prices';
const dlq = process.env.DLQ_TOPIC || 'alerts.dlq';
const maxAttempts = Number(process.env.KAFKA_MAX_ATTEMPTS || 3);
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
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

redis.on('error', (err) => console.error('redis error:', err.message));
db.on('error', (err) => console.error('postgres error:', err.message));

async function findCrossed(symbol, price) {
  if (config.store === 'hash') {
    const all = await redis.hgetall(hashKey(config.prefix, symbol));
    const members = Object.values(all);
    stats.comparisons += members.length;
    return members.map((member) => ({ member, alert: JSON.parse(member) }))
      .filter(({ alert }) => alert.direction === 'above'
        ? price >= alert.target_price
        : price <= alert.target_price);
  }

  const [above, below] = await Promise.all([
    redis.zrangebyscore(zsetKey(config.prefix, symbol, 'above'), '-inf', price),
    redis.zrangebyscore(zsetKey(config.prefix, symbol, 'below'), price, '+inf'),
  ]);
  stats.comparisons += above.length + below.length;
  return [...above, ...below].map((member) => ({ member, alert: JSON.parse(member) }));
}

async function claimAndQueue(hits, price, latencyMs) {
  if (hits.length === 0) return [];
  const { rows } = await db.query(
    `with requested as (
       select id from jsonb_to_recordset($1::jsonb) as input(id bigint)
     ),
     claimed as (
       update alerts a
          set status = 'triggered', triggered_at = now()
         from requested r
        where a.id = r.id and a.status = 'active'
        returning a.id, a.user_id, a.symbol, a.direction, a.target_price
     ),
     queued as (
       insert into trigger_outbox (alert_id, payload)
       select id,
              jsonb_build_object(
                'alert_id', id, 'user_id', user_id, 'symbol', symbol,
                'direction', direction, 'target_price', target_price,
                'price', $2::numeric, 'latency_ms', $3::integer
              )
         from claimed
       on conflict (alert_id) do nothing
       returning alert_id
     )
     select c.id, c.user_id, c.symbol, c.direction, c.target_price
       from claimed c
       join queued q on q.alert_id = c.id`,
    [JSON.stringify(hits.map(({ alert }) => ({ id: alert.id }))), price, latencyMs]
  );
  stats.notifications += rows.length;
  stats.duplicates += hits.length - rows.length;
  return rows;
}

async function removeHits(symbol, hits) {
  if (config.store === 'hash') {
    await redis.hdel(hashKey(config.prefix, symbol), ...hits.map(({ alert }) => String(alert.id)));
    return;
  }
  const pipe = redis.pipeline();
  for (const direction of ['above', 'below']) {
    const members = hits.filter(({ alert }) => alert.direction === direction).map(({ member }) => member);
    if (members.length > 0) pipe.zrem(zsetKey(config.prefix, symbol, direction), ...members);
  }
  const results = await pipe.exec();
  const failure = results.find((result) => result[0]);
  if (failure) throw failure[0];
}

async function processPrice(value) {
  const processingStartedAt = Date.now();
  const message = JSON.parse(value);
  const symbol = message.symbol;
  const price = Number(message.price);
  const priceTs = Number(message.ts) || Date.now();
  if (!symbol || !Number.isFinite(price)) throw new Error('invalid price message');
  const hits = await findCrossed(symbol, price);
  const latencyMs = Math.max(0, Date.now() - priceTs);
  await claimAndQueue(hits, price, latencyMs);
  if (hits.length > 0) await removeHits(symbol, hits);
  stats.prices += 1;
  stats.last_price_ts = priceTs;
  stats.processing_ms_total += Date.now() - processingStartedAt;
}

async function publishDeadLetter(message, error) {
  await producer.send({
    topic: dlq,
    messages: [{
      key: message.key?.toString() || 'unknown',
      value: JSON.stringify({
        topic,
        partition: message.partition,
        offset: message.offset,
        key: message.key?.toString() || null,
        value: message.value?.toString() || null,
        error: String(error),
        failed_at: new Date().toISOString(),
      }),
    }],
  });
}

async function persistStats() {
  const sample = {
    driver: 'kafka',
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
}

async function main() {
  await waitForTopics(kafka, [topic, dlq]);
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: false });
  console.log(JSON.stringify({ event: 'engine_ready', driver: 'kafka', topic, group: config.group }));

  const statsTimer = setInterval(() => {
    persistStats().catch((err) => console.error('stats write failed:', err.message));
  }, 1000);
  statsTimer.unref();

  await consumer.run({
    autoCommit: false,
    partitionsConsumedConcurrently: 12,
    eachBatchAutoResolve: false,
    eachBatch: async ({ batch, resolveOffset, heartbeat, isRunning }) => {
      for (const message of batch.messages) {
        if (!isRunning()) return;

        let failure;
        for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
          try {
            await processPrice(message.value.toString());
            failure = null;
            break;
          } catch (error) {
            failure = error;
            console.error(JSON.stringify({
              event: 'price_processing_retry',
              partition: batch.partition,
              offset: message.offset,
              attempt,
              error: error.message,
            }));
            if (attempt < maxAttempts) await sleep(attempt * 250);
          }
        }

        if (failure) {
          stats.failed += 1;
          await publishDeadLetter({
            ...message,
            partition: batch.partition,
          }, failure);
          console.error(JSON.stringify({
            event: 'price_sent_to_dlq',
            partition: batch.partition,
            offset: message.offset,
          }));
        }

        resolveOffset(message.offset);
        await heartbeat();
      }

      const lastMessage = batch.messages[batch.messages.length - 1];
      if (lastMessage) {
        await consumer.commitOffsets([{
          topic: batch.topic,
          partition: batch.partition,
          offset: (BigInt(lastMessage.offset) + 1n).toString(),
        }]);
      }
    },
  });
}

main().catch((error) => {
  console.error('Kafka engine failed:', error);
  process.exitCode = 1;
});

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, async () => {
    await consumer.stop().catch(() => {});
    await consumer.disconnect().catch(() => {});
    await producer.disconnect().catch(() => {});
    await redis.quit().catch(() => {});
    await db.end().catch(() => {});
    process.exit(0);
  });
}

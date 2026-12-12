import pg from 'pg';
import Redis from 'ioredis';
import { Kafka } from 'kafkajs';
import { config } from './config.js';

const db = new pg.Pool({ connectionString: config.databaseUrl, max: 4 });
const redis = new Redis(config.redisUrl);
const kafka = new Kafka({ clientId: 'stock-alert-outbox', brokers: config.kafkaBrokers });
const producer = kafka.producer();
const topic = process.env.ALERTS_CREATED_TOPIC || 'alerts.created';
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
let stopping = false;
let batchIds = [];

async function publishBatch() {
  batchIds = [];
  const client = await db.connect();
  try {
    await client.query('begin');
    const { rows } = await client.query(
      'select id, payload from outbox where processed_at is null order by id limit 200 for update skip locked'
    );
    if (rows.length === 0) {
      await client.query('commit');
      return 0;
    }
    batchIds = rows.map((row) => row.id);

    await producer.send({
      topic,
      messages: rows.map((row) => ({
        key: row.payload.symbol,
        value: JSON.stringify(row.payload),
      })),
    });
    await client.query('update outbox set processed_at = now(), attempts = attempts + 1, last_error = null where id = any($1::bigint[])', [
      rows.map((row) => row.id),
    ]);
    await client.query('commit');
    batchIds = [];
    return rows.length;
  } catch (error) {
    await client.query('rollback');
    throw error;
  } finally {
    client.release();
  }
}

async function main() {
  await producer.connect();
  console.log(JSON.stringify({ event: 'outbox_bridge_ready', topic }));
  while (!stopping) {
    try {
      const count = await publishBatch();
      const now = Date.now();
      await redis.hset('outbox:worker', 'last_seen_at', now);
      await redis.hset('outbox:worker', 'last_success_at', now);
      if (count > 0) await redis.hincrby('outbox:worker', 'processed_total', count);
      const processedTotal = Number(await redis.hget('outbox:worker', 'processed_total') || 0);
      const { rows } = await db.query('select count(*)::int as pending from outbox where processed_at is null');
      await redis.lpush('outbox:history', JSON.stringify({
        ts: now,
        processed_total: processedTotal,
        pending: rows[0].pending,
      }));
      await redis.ltrim('outbox:history', 0, 359);
      if (count === 0) await sleep(500);
    } catch (error) {
      console.error('outbox bridge failed; retrying:', error.message);
      if (batchIds.length > 0) {
        await db.query(
          'update outbox set attempts = attempts + 1, last_error = $1 where processed_at is null and id = any($2::bigint[])',
          [String(error.message).slice(0, 4000), batchIds]
        ).catch((dbError) => console.error('could not record outbox bridge failure:', dbError.message));
      }
      await redis.hset('outbox:worker', 'last_seen_at', Date.now()).catch((redisError) => {
        console.error('outbox bridge heartbeat failed:', redisError.message);
      });
      await sleep(1000);
    }
  }
}

main().catch((error) => {
  console.error('outbox bridge failed:', error);
  process.exitCode = 1;
});

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, async () => {
    stopping = true;
    await producer.disconnect().catch(() => {});
    await redis.quit().catch(() => {});
    await db.end().catch(() => {});
  });
}

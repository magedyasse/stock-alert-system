import pg from 'pg';
import { Kafka } from 'kafkajs';
import { config } from './config.js';

const db = new pg.Pool({ connectionString: config.databaseUrl, max: 4 });
const kafka = new Kafka({ clientId: 'stock-alert-trigger-outbox', brokers: config.kafkaBrokers });
const producer = kafka.producer();
const topic = process.env.ALERTS_TRIGGERED_TOPIC || 'alerts.triggered';
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
let stopping = false;

async function publishBatch() {
  const client = await db.connect();
  try {
    await client.query('begin');
    const { rows } = await client.query(
      'select id, alert_id, payload from trigger_outbox where processed_at is null order by id limit 200 for update skip locked'
    );
    if (rows.length === 0) {
      await client.query('commit');
      return 0;
    }

    await producer.send({
      topic,
      messages: rows.map((row) => ({
        key: row.payload.symbol,
        value: JSON.stringify(row.payload),
      })),
    });
    await client.query('update trigger_outbox set processed_at = now(), attempts = attempts + 1, last_error = null where id = any($1::bigint[])', [
      rows.map((row) => row.id),
    ]);
    await client.query('commit');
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
  console.log(JSON.stringify({ event: 'trigger_publisher_ready', topic }));
  while (!stopping) {
    try {
      const count = await publishBatch();
      if (count === 0) await sleep(500);
    } catch (error) {
      console.error('trigger publisher failed; retrying:', error.message);
      await sleep(1000);
    }
  }
}

main().catch((error) => {
  console.error('trigger publisher failed:', error);
  process.exitCode = 1;
});

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, async () => {
    stopping = true;
    await producer.disconnect().catch(() => {});
    await db.end().catch(() => {});
  });
}

import pg from 'pg';
import Redis from 'ioredis';
import { Kafka } from 'kafkajs';
import { config } from './config.js';
import { waitForTopics } from './kafka-ready.js';

const db = new pg.Pool({ connectionString: config.databaseUrl, max: 4 });
const kafka = new Kafka({ clientId: 'stock-alert-notifications', brokers: config.kafkaBrokers });
const consumer = kafka.consumer({
  groupId: process.env.NOTIFICATION_CONSUMER_GROUP || 'notifications',
});
const redis = new Redis(config.redisUrl);
const topic = process.env.ALERTS_TRIGGERED_TOPIC || 'alerts.triggered';
const dlq = process.env.DLQ_TOPIC || 'alerts.dlq';
const maxAttempts = Number(process.env.KAFKA_MAX_ATTEMPTS || 3);

async function saveNotification(value) {
  const event = JSON.parse(value);
  const { rowCount } = await db.query(
    `insert into notifications
       (alert_id, user_id, symbol, direction, target_price, price, latency_ms)
     values ($1, $2, $3, $4, $5, $6, $7)
     on conflict (alert_id) do nothing`,
    [
      event.alert_id,
      event.user_id,
      event.symbol,
      event.direction,
      event.target_price,
      event.price,
      event.latency_ms,
    ]
  );
  if (rowCount === 1) {
    console.log(JSON.stringify({
      event: 'notification',
      alert_id: event.alert_id,
      user_id: event.user_id,
      symbol: event.symbol,
      direction: event.direction,
      target_price: event.target_price,
      price: event.price,
      latency_ms: event.latency_ms,
    }));
  }
}

async function main() {
  await waitForTopics(kafka, [topic, dlq]);
  redis.on('error', (error) => console.error('notification heartbeat redis error:', error.message));
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: false });
  console.log(JSON.stringify({ event: 'notification_service_ready', topic }));
  const heartbeat = async () => {
    await redis.hset('notification:service', {
      driver: 'kafka',
      updated_at: Date.now(),
    });
  };
  await heartbeat();
  const heartbeatTimer = setInterval(() => {
    heartbeat().catch((error) => console.error('notification heartbeat failed:', error.message));
  }, 1000);
  heartbeatTimer.unref();
  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic: messageTopic, partition, message }) => {
      let failure;
      for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
        try {
          await saveNotification(message.value.toString());
          failure = null;
          break;
        } catch (error) {
          failure = error;
          console.error(JSON.stringify({
            event: 'notification_retry',
            partition,
            offset: message.offset,
            attempt,
            error: error.message,
          }));
          if (attempt < maxAttempts) await new Promise((resolve) => setTimeout(resolve, attempt * 250));
        }
      }

      if (failure) {
        await redis.hincrby('notification:service', 'failed', 1);
        await producer.send({
          topic: dlq,
          messages: [{
            key: message.key?.toString() || 'unknown',
            value: JSON.stringify({
              topic: messageTopic,
              partition,
              offset: message.offset,
              value: message.value.toString(),
              error: String(failure),
              failed_at: new Date().toISOString(),
            }),
          }],
        });
      }
      if (!failure) await redis.hincrby('notification:service', 'processed', 1);
      await consumer.commitOffsets([{
        topic: messageTopic,
        partition,
        offset: (BigInt(message.offset) + 1n).toString(),
      }]);
    },
  });
}

const producer = kafka.producer();
main().catch((error) => {
  console.error('notification service failed:', error);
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

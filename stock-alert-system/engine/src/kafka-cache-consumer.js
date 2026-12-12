import Redis from 'ioredis';
import { Kafka } from 'kafkajs';
import { config } from './config.js';
import { hashKey, zsetKey } from './keys.js';
import { waitForTopics } from './kafka-ready.js';

const redis = new Redis(config.redisUrl, { maxRetriesPerRequest: null });
const kafka = new Kafka({ clientId: 'stock-alert-cache', brokers: config.kafkaBrokers });
const consumer = kafka.consumer({ groupId: process.env.CACHE_CONSUMER_GROUP || 'alerts-cache' });
const topic = process.env.ALERTS_CREATED_TOPIC || 'alerts.created';
redis.on('error', (err) => console.error('redis error:', err.message));

async function cacheAlert(value) {
  const alert = JSON.parse(value);
  const member = JSON.stringify(alert);
  if (config.store === 'hash') {
    await redis.hset(hashKey(config.prefix, alert.symbol), String(alert.id), member);
  } else {
    await redis.zadd(
      zsetKey(config.prefix, alert.symbol, alert.direction),
      alert.target_price,
      member
    );
  }
}

async function main() {
  await waitForTopics(kafka, [topic]);
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  console.log(JSON.stringify({ event: 'alert_cache_consumer_ready', topic }));
  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic: messageTopic, partition, message }) => {
      await cacheAlert(message.value.toString());
      await consumer.commitOffsets([{
        topic: messageTopic,
        partition,
        offset: (BigInt(message.offset) + 1n).toString(),
      }]);
    },
  });
}

main().catch((error) => {
  console.error('alert cache consumer failed:', error);
  process.exitCode = 1;
});

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, async () => {
    await consumer.stop().catch(() => {});
    await consumer.disconnect().catch(() => {});
    await redis.quit().catch(() => {});
    process.exit(0);
  });
}

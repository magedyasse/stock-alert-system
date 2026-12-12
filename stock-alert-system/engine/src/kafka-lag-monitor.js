import Redis from 'ioredis';
import { Kafka } from 'kafkajs';
import { config } from './config.js';

const kafka = new Kafka({ clientId: 'stock-alert-lag-monitor', brokers: config.kafkaBrokers });
const admin = kafka.admin();
const redis = new Redis(config.redisUrl);
const topic = process.env.PRICE_TOPIC || 'prices';
const groupId = process.env.CONSUMER_GROUP || 'engine';
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
redis.on('error', (err) => console.error('redis error:', err.message));

async function main() {
  await admin.connect();
  console.log(JSON.stringify({ event: 'lag_monitor_ready', topic, group: groupId }));
  while (true) {
    try {
      const [ends, committed] = await Promise.all([
        admin.fetchTopicOffsets(topic),
        admin.fetchOffsets({ groupId, topic }),
      ]);
      const deadLetterOffsets = await admin.fetchTopicOffsets(process.env.DLQ_TOPIC || 'alerts.dlq');
      const metadata = await admin.fetchTopicMetadata({ topics: [topic] });
      const groups = await admin.describeGroups([groupId]);
      const group = groups.groups.find((item) => item.groupId === groupId);
      const byPartition = new Map(committed.map((item) => [item.partition, BigInt(item.offset || '0')]));
      let lag = 0n;
      for (const end of ends) {
        const endOffset = BigInt(end.offset || '0');
        const currentOffset = byPartition.get(end.partition) || 0n;
        if (endOffset > currentOffset) lag += endOffset - currentOffset;
      }
      const lagCount = Number(lag);
      await redis.hset('engine:stats', {
        driver: 'kafka',
        consumer_group: groupId,
        consumer_lag: lagCount,
        lag_updated_at: Date.now(),
      });
      await redis.hset('kafka:stats', {
        status: 'healthy',
        topic,
        group: groupId,
        partitions: metadata.topics.find((item) => item.name === topic)?.partitions.length || 0,
        active_consumers: group?.members.length || 0,
        group_state: group?.state || 'unknown',
        consumer_lag: lagCount,
        dead_letter_messages: deadLetterOffsets.reduce(
          (total, partition) => total + Math.max(0, Number(partition.high) - Number(partition.low)),
          0
        ),
        updated_at: Date.now(),
      });
      console.log(JSON.stringify({
        event: 'consumer_lag',
        topic,
        group: groupId,
        lag: lagCount,
      }));
    } catch (error) {
      console.error('consumer lag check failed:', error.message);
    }
    await sleep(2000);
  }
}

main().catch((error) => {
  console.error('lag monitor failed:', error);
  process.exitCode = 1;
});

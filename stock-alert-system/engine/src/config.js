// Every knob is an environment variable so docker-compose and the local
// scripts configure the same code path.
export const config = {
  streamDriver: process.env.STREAM_DRIVER || 'redis',
  kafkaBrokers: (process.env.KAFKA_BROKERS || '127.0.0.1:9092').split(','),
  redisUrl: process.env.REDIS_URL || 'redis://127.0.0.1:6379',
  databaseUrl:
    process.env.DATABASE_URL ||
    'postgres://postgres:postgres@127.0.0.1:5432/alerts',

  stream: process.env.PRICE_STREAM || 'prices',
  group: process.env.CONSUMER_GROUP || 'engine',
  consumer: process.env.CONSUMER_NAME || `engine-${process.env.HOSTNAME || process.pid}`,

  // hash = one Redis Hash per symbol (T2 naive), zset = sorted sets (T2 fix)
  store: process.env.ALERT_STORE || 'zset',
  prefix: process.env.ALERT_KEY_PREFIX || 'alerts',

  batch: Number(process.env.ENGINE_BATCH || 200),
  statsKey: process.env.ENGINE_STATS_KEY || 'engine:stats',
};

import Redis from 'ioredis';
import { Kafka } from 'kafkajs';
import { config } from './config.js';
import { waitForTopics } from './kafka-ready.js';

const args = Object.fromEntries(
  process.argv.slice(2).map((arg) => {
    const [key, value = 'true'] = arg.replace(/^--/, '').split('=');
    return [key, value];
  })
);

const symbolCount = Number(args.symbols || 5000);
const singleSymbol = args.symbol || null;
const rate = Number(args.rate || 5000);
const startPrice = Number(args.price || 100);
const volatility = Number(args.vol || 0.0005);
const drift = Number(args.drift || 0);
const duration = Number(args.duration || 0);
const stream = args.stream || config.stream;
const driver = args.driver || config.streamDriver;
const tickMs = 50;

const symbols = singleSymbol
  ? [singleSymbol]
  : Array.from({ length: symbolCount }, (_, i) => `SIM${String(i).padStart(4, '0')}`);

const prices = new Map(symbols.map((symbol) => [symbol, startPrice]));
const perTick = Math.max(1, Math.round((rate * tickMs) / 1000));
const redis = driver === 'redis' ? new Redis(config.redisUrl) : null;
const metricsRedis = redis || new Redis(config.redisUrl);
const kafka = driver === 'kafka' ? new Kafka({ clientId: 'stock-price-simulator', brokers: config.kafkaBrokers }) : null;
const producer = kafka?.producer({ idempotent: true, maxInFlightRequests: 1 });

redis?.on('error', (err) => console.error('redis error:', err.message));
if (metricsRedis !== redis) {
  metricsRedis.on('error', (err) => console.error('simulator metrics redis error:', err.message));
}

let cursor = 0;
let published = 0;
let stopping = false;
let finished = false;
const startedAt = Date.now();
let lastHistoryAt = 0;
const statsKey = 'simulator:stats';
const recentKey = 'simulator:recent';
const historyKey = 'simulator:history';
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function publishTick() {
  const now = Date.now();
  const messages = [];

  for (let i = 0; i < perTick; i += 1) {
    const symbol = symbols[cursor % symbols.length];
    cursor += 1;

    const previous = prices.get(symbol);
    const change = drift + (Math.random() * 2 - 1) * volatility;
    const price = Math.max(0.01, previous * (1 + change));
    prices.set(symbol, price);

    const value = {
      symbol,
      price: price.toFixed(2),
      previous_price: previous.toFixed(2),
      ts: String(now),
    };
    if (driver === 'kafka') {
      messages.push({ key: symbol, value: JSON.stringify(value), timestamp: String(now) });
    } else {
      messages.push(value);
    }
  }

  if (driver === 'kafka') {
    await producer.send({ topic: stream, messages });
  } else if (driver === 'redis') {
    const pipe = redis.pipeline();
    for (const message of messages) {
      pipe.xadd(
        stream,
        'MAXLEN',
        '~',
        1000000,
        '*',
        'symbol',
        message.symbol,
        'price',
        message.price,
        'ts',
        message.ts
      );
    }
    const results = await pipe.exec();
    const failed = results.find((result) => result[0]);
    if (failed) throw failed[0];
  } else {
    throw new Error(`Unsupported stream driver: ${driver}`);
  }

  await recordMetrics(messages, now);
  published += messages.length;
}

async function recordMetrics(messages, now) {
  const recordedMessages = driver === 'kafka'
    ? messages.map((message) => JSON.parse(message.value))
    : messages;
  const total = await metricsRedis.hincrby(statsKey, 'incoming', messages.length);
  const pipe = metricsRedis.pipeline();
  const last = recordedMessages[recordedMessages.length - 1];
  pipe.hset(statsKey, {
    driver,
    tracked_symbols: symbols.length,
    last_price_ts: now,
    updated_at: Date.now(),
    last_symbol: last.symbol,
    last_price: last.price,
    last_previous_price: last.previous_price,
    last_change: Number(last.price) - Number(last.previous_price),
  });
  for (const message of recordedMessages.slice(-5)) {
    const item = {
      symbol: message.symbol,
      price: message.price,
      previous_price: message.previous_price,
      change: Number(message.price) - Number(message.previous_price),
      ts: Number(message.ts),
      status: 'published',
    };
    pipe.lpush(recentKey, JSON.stringify(item));
  }
  pipe.ltrim(recentKey, 0, 99);
  if (now - lastHistoryAt >= 1000) {
    pipe.lpush(historyKey, JSON.stringify({
      ts: now,
      incoming: total,
      published: total,
    }));
    pipe.ltrim(historyKey, 0, 359);
    lastHistoryAt = now;
  }
  const results = await pipe.exec();
  const failed = results.find((result) => result[0]);
  if (failed) throw failed[0];
}

async function finish() {
  if (finished) return;
  finished = true;
  stopping = true;
  if (durationTimer) clearTimeout(durationTimer);
  const seconds = (Date.now() - startedAt) / 1000;
  console.log(
    JSON.stringify({
      event: 'simulator_stopped',
      published,
      seconds: Number(seconds.toFixed(2)),
      actual_rate: Number((published / seconds).toFixed(1)),
      target_rate: rate,
      symbols: symbols.length,
      driver,
    })
  );
  if (producer) await producer.disconnect();
  if (redis) await redis.quit();
  if (metricsRedis !== redis) await metricsRedis.quit();
}

const durationTimer = duration > 0 ? setTimeout(() => { stopping = true; }, duration * 1000) : null;
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => { stopping = true; });
}

try {
  if (producer) {
    await waitForTopics(kafka, [stream]);
    await producer.connect();
  }
  console.log(
    JSON.stringify({
      event: 'simulator_started',
      symbols: symbols.length,
      target_rate: rate,
      price: startPrice,
      volatility,
      drift,
      stream,
      driver,
    })
  );

  while (!stopping) {
    const tickStartedAt = Date.now();
    await publishTick();
    await sleep(Math.max(0, tickMs - (Date.now() - tickStartedAt)));
  }
} catch (error) {
  try {
    await metricsRedis.hincrby(statsKey, 'failed', perTick);
  } catch (metricsError) {
    console.error('simulator failure metric could not be recorded:', metricsError.message);
  }
  console.error('simulator failed:', error);
  process.exitCode = 1;
} finally {
  await finish();
}

#!/usr/bin/env node
import { execFileSync } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import Redis from 'ioredis';
import pg from 'pg';
import { Kafka } from 'kafkajs';

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, '..', '..');
const api = process.env.API || 'http://127.0.0.1:8000';
const databaseUrl =
  process.env.DATABASE_URL || 'postgres://postgres:postgres@127.0.0.1:15432/alerts';
const redisUrl = process.env.REDIS_URL || 'redis://127.0.0.1:6379';
const brokers = (process.env.KAFKA_BROKERS || '127.0.0.1:9094').split(',');
const topic = process.env.PRICE_TOPIC || 'prices';
const groupId = process.env.CONSUMER_GROUP || 'engine';
const dlqTopic = process.env.DLQ_TOPIC || 'alerts.dlq';
const db = new pg.Pool({ connectionString: databaseUrl, max: 4 });
const redis = new Redis(redisUrl);
const kafka = new Kafka({ clientId: 'kafka-failover-acceptance', brokers });
const admin = kafka.admin();
const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
const symbols = Array.from({ length: 12 }, (_, i) => `FAILOVER${String(i).padStart(2, '0')}`);
let stoppedContainer;
let trafficRunning = false;
let trafficTask;
let trafficError;
let flowMessages = 0;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function compose(args) {
  return execFileSync('docker', ['compose', '--profile', 'kafka', ...args], {
    cwd: root,
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
}

async function waitForStableGroup(memberCount, timeoutMs = 30000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = await admin.describeGroups([groupId]);
    const group = result.groups.find((item) => item.groupId === groupId);
    if (group?.state === 'Stable' && group.members.length === memberCount) return group;
    await sleep(500);
  }
  throw new Error(`Kafka engine group "${groupId}" did not stabilize with ${memberCount} member(s)`);
}

async function waitForNotifications(alertIds, timeoutMs = 30000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const { rows } = await db.query(
      'select count(*)::int as n from notifications where alert_id = any($1::bigint[])',
      [alertIds]
    );
    if (rows[0].n === alertIds.length) return;
    await sleep(500);
  }
  throw new Error('not all failover test notifications arrived before timeout');
}

async function verifyPartitioning() {
  const metadata = await admin.fetchTopicMetadata({ topics: [topic] });
  const topicMetadata = metadata.topics.find((item) => item.name === topic);
  if (topicMetadata?.partitions.length !== 12) {
    throw new Error(`expected 12 partitions for "${topic}", found ${topicMetadata?.partitions.length ?? 0}`);
  }

  const key = `ORDERING-PROBE-${Date.now()}`;
  const value = JSON.stringify({ symbol: key, price: '100', ts: String(Date.now()) });
  const [first] = await producer.send({
    topic,
    messages: [{ key, value }],
  });
  const [second] = await producer.send({
    topic,
    messages: [{ key, value }],
  });
  if (first.partition !== second.partition || BigInt(second.baseOffset) <= BigInt(first.baseOffset)) {
    throw new Error('same-symbol price messages did not retain partition and offset order');
  }
  console.log(`0. topic has 12 partitions; repeated symbol key stayed ordered on partition ${first.partition}`);
}

async function verifyDeadLetter() {
  const consumer = kafka.consumer({ groupId: `failover-dlq-${Date.now()}` });
  const malformed = `invalid-price-${Date.now()}`;
  let timer;
  await consumer.connect();
  await consumer.subscribe({ topic: dlqTopic, fromBeginning: false });

  const deadLetter = new Promise((resolve, reject) => {
    timer = setTimeout(() => reject(new Error('failed price was not delivered to the DLQ')), 15000);
    consumer.run({
      autoCommit: false,
      eachMessage: async ({ message }) => {
        const event = JSON.parse(message.value.toString());
        if (event.topic === topic && event.value === malformed) resolve(event);
      },
    }).catch(reject);
  });

  try {
    await producer.send({
      topic,
      messages: [{ partition: 0, key: 'DLQ-PROBE', value: malformed }],
    });
    const event = await deadLetter;
    if (!event.error) throw new Error('DLQ record did not include the processing error');
    console.log('3. repeated malformed price was moved to alerts.dlq');
  } finally {
    clearTimeout(timer);
    await consumer.stop().catch(() => {});
    await consumer.disconnect().catch(() => {});
  }
}

async function main() {
  await Promise.all([admin.connect(), producer.connect()]);
  const containers = compose(['ps', '-q', 'engine']).split(/\r?\n/).filter(Boolean);
  if (containers.length < 2) throw new Error('start Kafka mode with at least two engine replicas');
  for (const id of containers) {
    const env = execFileSync('docker', ['inspect', '--format', '{{range .Config.Env}}{{println .}}{{end}}', id], {
      encoding: 'utf8',
    });
    if (
      !env.split(/\r?\n/).includes('STREAM_DRIVER=kafka') ||
      !env.split(/\r?\n/).includes(`CONSUMER_GROUP=${groupId}`) ||
      !env.split(/\r?\n/).includes(`PRICE_TOPIC=${topic}`)
    ) {
      throw new Error(`engine containers are not configured for Kafka topic "${topic}" and group "${groupId}"`);
    }
  }

  await waitForStableGroup(2);
  await verifyPartitioning();
  const created = await Promise.all(symbols.map(async (symbol) => {
    const response = await fetch(`${api}/api/alerts`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({ user_id: 90001, symbol, target_price: 1000, direction: 'above' }),
    });
    const body = await response.json();
    if (response.status !== 201) throw new Error(`alert creation failed for ${symbol}: HTTP ${response.status}`);
    return { symbol, id: body.id };
  }));
  const alertIds = created.map((item) => item.id);

  const cacheDeadline = Date.now() + 20000;
  while (Date.now() < cacheDeadline) {
    const cached = await Promise.all(created.map(({ symbol }) => redis.zcard(`alerts:zset:${symbol}:above`)));
    if (cached.every((count) => count === 1)) break;
    await sleep(250);
  }
  const cached = await Promise.all(created.map(({ symbol }) => redis.zcard(`alerts:zset:${symbol}:above`)));
  if (!cached.every((count) => count === 1)) throw new Error('created alerts were not all delivered to Redis');

  trafficRunning = true;
  trafficTask = (async () => {
    while (trafficRunning) {
      try {
        await producer.send({
          topic,
          messages: [{
            key: 'FAILOVER-TRAFFIC',
            value: JSON.stringify({ symbol: 'FAILOVER-TRAFFIC', price: 100, ts: String(Date.now()) }),
          }],
        });
        flowMessages += 1;
      } catch (error) {
        trafficError = error;
        return;
      }
      await sleep(100);
    }
  })();
  await sleep(500);
  stoppedContainer = containers[0];
  execFileSync('docker', ['stop', stoppedContainer], { stdio: 'inherit' });
  console.log('1. stopped one of two Kafka engine consumers while price messages were flowing');
  await waitForStableGroup(1);
  console.log('2. remaining engine owns all 12 price partitions');

  await producer.send({
    topic,
    messages: created.map(({ symbol }, partition) => ({
      partition,
      key: symbol,
      value: JSON.stringify({ symbol, price: 1001, ts: String(Date.now()) }),
    })),
  });
  await waitForNotifications(alertIds);
  await verifyDeadLetter();

  const { rows } = await db.query(
    `select count(*) filter (where a.status = 'triggered')::int as triggered,
            count(n.alert_id)::int as notifications,
            count(distinct n.alert_id)::int as distinct_notifications
       from alerts a left join notifications n on n.alert_id = a.id
      where a.id = any($1::bigint[])`,
    [alertIds]
  );
  const result = rows[0];
  const passed =
    result.triggered === symbols.length &&
    result.notifications === symbols.length &&
    result.distinct_notifications === symbols.length;
  console.log(JSON.stringify({
    event: 'kafka_failover_result',
    price_partitions: symbols.length,
    triggered_alerts: result.triggered,
    notifications: result.notifications,
    distinct_notifications: result.distinct_notifications,
  }, null, 2));
  console.log(passed
    ? 'RESULT: PASS - the remaining consumer processed all partitions with no lost or duplicate alerts'
    : 'RESULT: FAIL');
  trafficRunning = false;
  await trafficTask;
  if (trafficError) throw trafficError;
  if (flowMessages < 2) throw new Error('insufficient price traffic during consumer failover');
  console.log(`price messages published during failover: ${flowMessages}`);
  if (!passed) process.exitCode = 1;
}

try {
  await main();
} catch (error) {
  console.error(error);
  process.exitCode = 1;
} finally {
  trafficRunning = false;
  if (trafficTask) await trafficTask.catch(() => {});
  if (stoppedContainer) {
    execFileSync('docker', ['start', stoppedContainer], { stdio: 'inherit' });
    await sleep(5000);
  }
  await Promise.all([
    producer.disconnect().catch(() => {}),
    admin.disconnect().catch(() => {}),
    redis.quit().catch(() => {}),
    db.end().catch(() => {}),
  ]);
}

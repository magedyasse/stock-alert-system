const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export async function waitForTopics(kafka, topics, timeoutMs = 120000) {
  const admin = kafka.admin();
  const deadline = Date.now() + timeoutMs;
  let lastError;

  while (Date.now() < deadline) {
    try {
      await admin.connect();
      await admin.fetchTopicMetadata({ topics });
      await admin.disconnect();
      return;
    } catch (error) {
      lastError = error;
      await admin.disconnect().catch(() => {});
      await sleep(1000);
    }
  }

  throw new Error(`Kafka topics unavailable (${topics.join(', ')}): ${lastError?.message}`);
}

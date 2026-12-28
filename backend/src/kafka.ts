import { KafkaJS } from '@confluentinc/kafka-javascript';
import { config } from './config.ts';
import { errorText, log, sleep } from './log.ts';

const QUIET_MS = 5000;
let lastProblem = 0;

// The client reports every failed connection attempt. One short line per 5 seconds is enough for us.
const logger: KafkaJS.Logger = {
  info: () => {},
  debug: () => {},
  warn: () => {},
  error: (message) => {
    if (Date.now() - lastProblem < QUIET_MS) return;
    lastProblem = Date.now();
    log('KAFKA', `client problem: ${message}`);
  },
  namespace: () => logger,
  setLogLevel: () => {},
};

export function createKafka(clientId: string) {
  return new KafkaJS.Kafka({
    kafkaJS: { clientId, brokers: config.brokers, logger, logLevel: KafkaJS.logLevel.ERROR },
  });
}

const DAY_MS = String(24 * 60 * 60 * 1000);

/** Creates the three topics. Safe to call again: topics that exist are left alone. */
export async function createTopics(admin: KafkaJS.Admin) {
  const news = {
    numPartitions: config.partitions,
    replicationFactor: config.replicationFactor,
    configEntries: [
      { name: 'retention.ms', value: DAY_MS }, // events are deleted by age, not because someone read them
      // With 3 copies, a write must reach at least 2 of them. With 1 copy, 1 is all we have.
      { name: 'min.insync.replicas', value: config.replicationFactor >= 3 ? '2' : '1' },
    ],
  };
  await admin.createTopics({
    topics: [
      { topic: config.topics.raw, ...news },
      { topic: config.topics.enriched, ...news },
      {
        // Only the newest counts per category matter, so Kafka may clean up older values of a key.
        topic: config.topics.trending,
        numPartitions: 1,
        replicationFactor: config.replicationFactor,
        configEntries: [{ name: 'cleanup.policy', value: 'compact' }],
      },
    ],
  });
}

/** Keeps trying until Kafka answers, so the app does not depend on start order. */
export async function connectAdmin(clientId: string) {
  const admin = createKafka(clientId).admin();
  for (;;) {
    try {
      await admin.connect();
      await createTopics(admin);
      log('KAFKA', `connected to ${config.brokers.join(', ')}, topics are ready`);
      return admin;
    } catch (error) {
      log('KAFKA', `not ready yet: ${errorText(error)}. Trying again in 2 s`);
      await sleep(2000);
    }
  }
}

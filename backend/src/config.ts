// All settings in one place. Every value can be changed with an environment variable.
const num = (name: string, fallback: number) => Number(process.env[name] ?? fallback);

// Tests set a prefix, so they never touch the topics and groups of the demo.
const prefix = process.env.KAFKA_PREFIX ?? '';

export const config = {
  port: num('PORT', 3000),
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
  replicationFactor: num('REPLICATION_FACTOR', 1),

  prefix,
  topics: {
    raw: `${prefix}raw-news`,
    enriched: `${prefix}enriched-news`,
    trending: `${prefix}trending`,
  },
  partitions: 3,

  newsPerSecond: num('NEWS_PER_SECOND', 28),
  // Simulated work. It gives each enrichment consumer a limited speed, so lag becomes visible.
  enrichWorkMs: num('ENRICH_WORK_MS', 75),
  // Simulated work for the replay, so we can watch it move. With 0 it finishes too fast to see.
  replayWorkMs: num('REPLAY_WORK_MS', 2),
  trendingWindowMs: num('TRENDING_WINDOW_MS', 60_000),

  commitIntervalMs: num('COMMIT_INTERVAL_MS', 1000),
  // If Kafka hears nothing from a consumer for this long, it declares the consumer dead.
  sessionTimeoutMs: num('SESSION_TIMEOUT_MS', 10_000),
  heartbeatIntervalMs: 1000,
  maxConsumersPerGroup: 5,
};

// Reads enriched-news, counts tags in a sliding time window, writes to trending.
import { config } from '../config.ts';
import type { Service } from '../consumer.ts';
import { createKafka } from '../kafka.ts';
import { errorText, log } from '../log.ts';
import type { Category, EnrichedArticle, TrendingUpdate } from '../types.ts';

const PUBLISH_EVERY_MS = 2000;

/** Tag counts of the last `windowMs`, measured by the time inside the events, not by our clock. */
export class TrendingWindow {
  // Stored by article id, so the same article delivered twice is still counted once.
  private readonly articles = new Map<string, { article: EnrichedArticle; partition: number }>();
  private newest = 0;
  private readonly windowMs: number;

  constructor(windowMs: number) {
    this.windowMs = windowMs;
  }

  add(article: EnrichedArticle, partition: number) {
    this.newest = Math.max(this.newest, article.publishedAt);
    this.articles.set(article.id, { article, partition });
  }

  dropPartition(partition: number) {
    for (const [id, entry] of this.articles) if (entry.partition === partition) this.articles.delete(id);
  }

  counts(): Map<Category, Record<string, number>> {
    const result = new Map<Category, Record<string, number>>();
    for (const [id, { article }] of this.articles) {
      if (article.publishedAt <= this.newest - this.windowMs) {
        this.articles.delete(id); // too old: it left the window
        continue;
      }
      const counts = result.get(article.category) ?? {};
      for (const tag of article.tags) counts[tag] = (counts[tag] ?? 0) + 1;
      result.set(article.category, counts);
    }
    return result;
  }
}

export async function createTrending(clientId: string): Promise<Service> {
  const producer = createKafka(clientId).producer({ kafkaJS: { acks: -1, idempotent: true } });
  await producer.connect();
  const window = new TrendingWindow(config.trendingWindowMs);

  const publish = async () => {
    // One event per category, with the category as key. A category lives in one partition,
    // so exactly one trending consumer sees all of it and its count is complete.
    const messages = [...window.counts()].map(([category, counts]) => {
      const update: TrendingUpdate = { category, counts, windowMs: config.trendingWindowMs };
      return { key: category, value: JSON.stringify(update) };
    });
    if (messages.length === 0) return;
    await producer
      .send({ topic: config.topics.trending, messages })
      .catch((error) => log('TRENDING', `${clientId} could not publish: ${errorText(error)}`));
  };
  const timer = setInterval(publish, PUBLISH_EVERY_MS);

  return {
    topics: [config.topics.enriched],
    async onEvent(value, { partition }) {
      window.add(value as EnrichedArticle, partition);
    },
    onPartitionLost: (_topic, partition) => window.dropPartition(partition),
    async close() {
      clearInterval(timer);
      await producer.disconnect();
    },
  };
}

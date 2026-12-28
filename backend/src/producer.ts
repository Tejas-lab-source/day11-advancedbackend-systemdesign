import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { config } from './config.ts';
import { createKafka } from './kafka.ts';
import { errorText, log } from './log.ts';
import { makeArticle } from './news.ts';

const TICK_MS = 250;

/** Writes fake articles to raw-news at a steady speed. */
export class NewsProducer {
  sent = 0;
  private timer: NodeJS.Timeout | null = null;
  private counter = 0;
  private readonly runId = Date.now().toString(36); // keeps ids unique after a restart
  private readonly producer: KafkaJS.Producer;

  constructor() {
    // acks: -1 = wait for all in-sync replicas. idempotent = a network retry cannot write an event twice.
    this.producer = createKafka('news-producer').producer({ kafkaJS: { acks: -1, idempotent: true } });
  }

  get running() {
    return this.timer !== null;
  }

  connect() {
    return this.producer.connect();
  }

  start() {
    if (this.timer) return;
    this.timer = setInterval(() => void this.tick(), TICK_MS);
    log('PRODUCER', `started: ${config.newsPerSecond} simulated articles per second`);
  }

  pause() {
    if (!this.timer) return;
    clearInterval(this.timer);
    this.timer = null;
    log('PRODUCER', `paused after ${this.sent} articles`);
  }

  private tick() {
    return this.send(Math.round((config.newsPerSecond * TICK_MS) / 1000));
  }

  async send(count: number) {
    const articles = Array.from({ length: count }, () => makeArticle(`${this.runId}-${++this.counter}`));
    try {
      await this.producer.send({
        topic: config.topics.raw,
        // The key decides the partition: same category -> same partition -> order is kept.
        messages: articles.map((article) => ({ key: article.category, value: JSON.stringify(article) })),
      });
      this.sent += count;
    } catch (error) {
      log('PRODUCER', `could not write ${count} articles: ${errorText(error)}`);
    }
  }

  async stop() {
    this.pause();
    await this.producer.disconnect();
  }
}

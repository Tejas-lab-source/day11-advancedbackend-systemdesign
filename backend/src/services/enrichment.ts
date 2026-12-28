// Reads raw-news, adds tags and a sentiment, writes to enriched-news.
import { config } from '../config.ts';
import type { Service } from '../consumer.ts';
import { createKafka } from '../kafka.ts';
import { sleep } from '../log.ts';
import { PHRASES, SUBJECTS } from '../news.ts';
import type { EnrichedArticle, RawArticle, Sentiment } from '../types.ts';

const ALL_SUBJECTS = Object.values(SUBJECTS).flat();

export function findTags(headline: string): string[] {
  const text = headline.toLowerCase();
  return ALL_SUBJECTS.filter((subject) => text.includes(subject));
}

/** Very simple on purpose: it looks for known phrases. A real system would use a language model. */
export function findSentiment(headline: string): Sentiment {
  if (PHRASES.positive.some((phrase) => headline.includes(phrase))) return 'positive';
  if (PHRASES.negative.some((phrase) => headline.includes(phrase))) return 'negative';
  return 'neutral';
}

export function enrich(article: RawArticle, enrichedBy: string): EnrichedArticle {
  return {
    ...article,
    tags: findTags(article.headline),
    sentiment: findSentiment(article.headline),
    enrichedBy,
  };
}

export async function createEnrichment(clientId: string): Promise<Service> {
  const producer = createKafka(clientId).producer({ kafkaJS: { acks: -1, idempotent: true } });
  await producer.connect();
  return {
    topics: [config.topics.raw],
    async onEvent(value) {
      const article = value as RawArticle;
      await sleep(config.enrichWorkMs); // simulated slow work
      await producer.send({
        topic: config.topics.enriched,
        messages: [{ key: article.category, value: JSON.stringify(enrich(article, clientId)) }],
      });
    },
    close: () => producer.disconnect(),
  };
}

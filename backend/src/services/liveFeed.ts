// Reads enriched-news and trending, and passes both to the server, which shows them in the dashboard.
import { config } from '../config.ts';
import type { Service } from '../consumer.ts';
import type { EnrichedArticle, TrendingUpdate, WorkerMessage } from '../types.ts';

export function createLiveFeed(send: (message: WorkerMessage) => void): Service {
  return {
    topics: [config.topics.enriched, config.topics.trending],
    async onEvent(value, { topic }) {
      if (topic === config.topics.enriched) send({ type: 'article', article: value as EnrichedArticle });
      else send({ type: 'trending', update: value as TrendingUpdate });
    },
  };
}

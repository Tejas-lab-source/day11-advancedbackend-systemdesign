// A "new service" that was added late. It has its own group, so it starts at the oldest event
// and counts every article ever written, while the other groups continue as before.
import { config } from '../config.ts';
import type { Service } from '../consumer.ts';
import { sleep } from '../log.ts';
import type { RawArticle, ReplayProgress, WorkerMessage } from '../types.ts';

export function createReplay(groupId: string, send: (message: WorkerMessage) => void): Service {
  const progress: ReplayProgress = {
    groupId,
    firstOffsets: {},
    processed: 0,
    byCategory: {},
    startedAt: Date.now(),
    caughtUpAfterMs: null, // filled in by the server, which knows the lag
  };
  const timer = setInterval(() => send({ type: 'replay', progress }), 500);

  return {
    topics: [config.topics.raw],
    async onEvent(value, { partition, offset }) {
      const { category } = value as RawArticle;
      progress.firstOffsets[partition] ??= offset;
      progress.processed++;
      progress.byCategory[category] = (progress.byCategory[category] ?? 0) + 1;
      if (config.replayWorkMs > 0) await sleep(config.replayWorkMs);
    },
    async close() {
      clearInterval(timer);
    },
  };
}

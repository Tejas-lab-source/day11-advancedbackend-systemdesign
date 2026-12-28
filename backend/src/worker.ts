// Entry point of ONE consumer process. The server starts it with: worker.ts <role> <clientId> <groupId>
import { runConsumer, type Service } from './consumer.ts';
import { errorText, log } from './log.ts';
import { createEnrichment } from './services/enrichment.ts';
import { createLiveFeed } from './services/liveFeed.ts';
import { createReplay } from './services/replay.ts';
import { createTrending } from './services/trending.ts';
import type { Role, WorkerMessage } from './types.ts';

const [role, clientId, groupId] = process.argv.slice(2) as [Role, string, string];

const send = (message: WorkerMessage) => {
  if (process.connected) process.send!(message);
};
const report = (tag: string, text: string) => {
  log(tag, text);
  send({ type: 'event', tag, text });
};

function createService(): Service | Promise<Service> {
  switch (role) {
    case 'enrichment': return createEnrichment(clientId);
    case 'trending': return createTrending(clientId);
    case 'live-feed': return createLiveFeed(send);
    case 'replay': return createReplay(groupId, send);
  }
}

process.on('SIGINT', () => {}); // Ctrl+C also reaches this process; the server stops us in the right order
process.on('disconnect', () => process.exit(0)); // the server is gone, so there is no one to report to

try {
  const stop = await runConsumer(clientId, groupId, await createService(), report, (partitions) =>
    send({ type: 'partitions', partitions }));
  process.on('message', async (message) => {
    if (message !== 'stop') return;
    await stop();
    process.exit(0);
  });
  send({ type: 'ready' });
} catch (error) {
  report('KAFKA', `${clientId} could not start: ${errorText(error)}`);
  process.exit(1);
}

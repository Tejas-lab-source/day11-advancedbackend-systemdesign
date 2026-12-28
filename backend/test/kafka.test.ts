// The failure cases against a REAL Kafka broker. Start one first: npm run dev:kafka
// Run with: npm run test:kafka
import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';

// Settings must be ready before config.ts is loaded. Consumer processes inherit them.
process.env.KAFKA_PREFIX = `test-${Date.now()}-`;
process.env.SESSION_TIMEOUT_MS = '6000'; // the shortest time the broker allows
process.env.ENRICH_WORK_MS = '20';
process.env.REPLAY_WORK_MS = '0';

const { config } = await import('../src/config.ts');
const { ConsumerManager, groupIdOf } = await import('../src/consumerManager.ts');
const { connectAdmin, createKafka } = await import('../src/kafka.ts');
const { KafkaMonitor } = await import('../src/monitor.ts');
const { NewsProducer } = await import('../src/producer.ts');
const { sleep } = await import('../src/log.ts');
const { totalLag } = await import('../src/lag.ts');

const admin = await connectAdmin('test-admin');
const monitor = new KafkaMonitor(admin);
const manager = new ConsumerManager();
const producer = new NewsProducer();
const enrichment = groupIdOf('enrichment');
const replayGroup = `${config.prefix}replay`;

const rows = (groupId: string) => monitor.partitionRows(groupId, [config.topics.raw], (name) => manager.ownerOf(groupId, name));

async function waitFor<T>(text: string, read: () => Promise<T>, isDone: (value: T) => boolean, timeoutMs = 30_000): Promise<T> {
  const started = Date.now();
  for (;;) {
    const value = await read();
    if (isDone(value)) return value;
    if (Date.now() - started > timeoutMs) assert.fail(`Timeout: ${text}. Last value: ${JSON.stringify(value)}`);
    await sleep(250);
  }
}
/** Waits until Kafka calls the group stable and every partition has an owner. Returns partitions per consumer. */
const settled = (members: number) =>
  waitFor(`${members} consumers in a stable group`,
    async () => ({
      state: (await monitor.groupStates()).get(enrichment),
      counts: manager.inGroup(enrichment).map((consumer) => consumer.partitions.length).sort(),
    }),
    ({ state, counts }) =>
      state === 'Stable' && counts.length === members &&
      counts.reduce((sum, count) => sum + count, 0) === config.partitions &&
      // Every consumer that can have a partition has one.
      counts.filter((count) => count > 0).length === Math.min(members, config.partitions));

/** Reads a whole topic with a throwaway group and returns every event in it. */
async function readAll(topic: string) {
  const expected = (await admin.fetchTopicOffsets(topic)).reduce((sum, p) => sum + Number(p.high), 0);
  const events: { partition: number; key: string; id: string }[] = [];
  const consumer = createKafka('test-reader').consumer({
    kafkaJS: { groupId: `${config.prefix}reader-${Date.now()}`, fromBeginning: true, autoCommit: false },
  });
  await consumer.connect();
  await consumer.subscribe({ topics: [topic] });
  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      events.push({ partition, key: message.key!.toString(), id: JSON.parse(message.value!.toString()).id });
    },
  });
  await waitFor(`reading ${expected} events`, async () => events.length, (count) => count >= expected);
  await consumer.disconnect();
  return events;
}

before(() => producer.connect());

after(async () => {
  await producer.stop();
  await manager.stopAll();
  await monitor.close();
  await admin.deleteTopics({ topics: Object.values(config.topics) });
  await admin.disconnect();
});

test('the same key always goes to the same partition', async () => {
  await producer.send(300);
  const partitionsOfKey = new Map<string, Set<number>>();
  for (const { key, partition } of await readAll(config.topics.raw)) {
    partitionsOfKey.set(key, (partitionsOfKey.get(key) ?? new Set()).add(partition));
  }
  assert.equal(partitionsOfKey.size, 6);
  for (const partitions of partitionsOfKey.values()) assert.equal(partitions.size, 1);
});

test('with 4 consumers and 3 partitions, one consumer is idle', async () => {
  for (let i = 0; i < 4; i++) manager.add('enrichment');
  const { counts } = await settled(4);
  assert.deepEqual(counts, [0, 1, 1, 1]);
});

test('without consumers the lag grows, and a new consumer catches up from the committed offset', async () => {
  await waitFor('lag 0', () => rows(enrichment), (r) => totalLag(r) === 0);
  await manager.stopAll();
  const committedBefore = (await rows(enrichment)).map((r) => r.committed);
  await producer.send(120);
  const waiting = await rows(enrichment);
  assert.equal(totalLag(waiting), 120);
  assert.deepEqual(waiting.map((r) => r.committed), committedBefore); // Kafka kept the bookmark

  manager.add('enrichment');
  await waitFor('catching up', () => rows(enrichment), (r) => totalLag(r) === 0);
});

test('a clean stop moves the partitions to the other consumer', async () => {
  const second = manager.add('enrichment');
  await settled(2);
  await manager.stop(second.id);
  const { counts } = await settled(1);
  assert.deepEqual(counts, [3]);
});

test('a crash before the commit loses nothing, but creates duplicates', async () => {
  await manager.stopAll();
  process.env.COMMIT_INTERVAL_MS = '600000'; // this consumer will crash before its first commit
  const victim = manager.add('enrichment');
  delete process.env.COMMIT_INTERVAL_MS;
  await settled(1);
  const enrichedBefore = (await readAll(config.topics.enriched)).length;
  await producer.send(60);
  await waitFor('all 60 processed', async () =>
    (await admin.fetchTopicOffsets(config.topics.enriched)).reduce((sum, p) => sum + Number(p.high), 0),
    (count) => count >= enrichedBefore + 60);
  await manager.crash(victim.id);
  assert.equal(totalLag(await rows(enrichment)), 60); // processed, but Kafka does not know it

  manager.add('enrichment'); // it has to wait until the session of the dead consumer is over
  await waitFor('catching up', () => rows(enrichment), (r) => totalLag(r) === 0);
  const rawIds = (await readAll(config.topics.raw)).map((e) => e.id);
  const enrichedIds = (await readAll(config.topics.enriched)).map((e) => e.id);
  assert.deepEqual(new Set(enrichedIds), new Set(rawIds)); // nothing lost
  assert.equal(enrichedIds.length - rawIds.length, 60); // each of the 60 was done twice
});

test('a replay group starts at offset 0 and does not move the other group', async () => {
  const before = (await rows(enrichment)).map((r) => r.committed);
  const firstOffsets: Record<string, number> = {};
  manager.on('message', (message) => {
    if (message.type === 'replay') Object.assign(firstOffsets, message.progress.firstOffsets);
  });
  manager.add('replay', replayGroup);
  const replayed = await waitFor('replay', () => rows(replayGroup), (r) => totalLag(r) === 0);
  assert.equal(replayed.reduce((sum, r) => sum + r.committed!, 0), 480); // 300 + 120 + 60
  await waitFor('progress message', async () => firstOffsets, (offsets) => Object.keys(offsets).length === 3);
  assert.deepEqual(firstOffsets, { 0: 0, 1: 0, 2: 0 });
  assert.deepEqual((await rows(enrichment)).map((r) => r.committed), before);
});

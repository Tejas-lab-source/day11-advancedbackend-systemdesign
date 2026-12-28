// The heart of the project: read -> process -> commit.
import { KafkaJS } from '@confluentinc/kafka-javascript';
import { config } from './config.ts';
import { createKafka } from './kafka.ts';
import { errorText } from './log.ts';
import { OffsetTracker } from './offsetTracker.ts';

const ASSIGN_PARTITIONS = -175; // librdkafka's code for "you received partitions"

export interface EventInfo {
  topic: string;
  partition: number;
  offset: number;
}

/** What each service (enrichment, trending, live feed, replay) has to provide. */
export interface Service {
  topics: string[];
  onEvent(value: unknown, info: EventInfo): Promise<void>;
  /** Called when a partition moves to another consumer. */
  onPartitionLost?(topic: string, partition: number): void;
  close?(): Promise<void>;
}

export async function runConsumer(
  clientId: string,
  groupId: string,
  service: Service,
  report: (tag: string, text: string) => void,
  onOwnedChanged: (partitions: string[]) => void,
) {
  const tracker = new OffsetTracker();
  const owned = new Set<string>();
  let stopping = false;
  let currentEvent = Promise.resolve();
  let commits = Promise.resolve();

  // Commits run one after another, so an old commit can never overtake a newer one.
  const commit = () => (commits = commits.then(async () => {
    const offsets = tracker.uncommitted();
    if (offsets.length === 0) return;
    try {
      await consumer.commitOffsets(offsets);
      tracker.markCommitted(offsets);
    } catch (error) {
      // Not fatal: we try again later. If we crash before that, these events are processed twice.
      report('COMMIT', `${clientId} commit failed: ${errorText(error)}`);
    }
  }));

  const consumer = createKafka(clientId).consumer({
    kafkaJS: {
      groupId,
      fromBeginning: true, // only used when the group has no committed offset yet
      autoCommit: false, // we decide when to commit: after processing
      sessionTimeout: config.sessionTimeoutMs,
      heartbeatInterval: config.heartbeatIntervalMs,
      // In a rebalance, only the partitions that must move are taken away.
      partitionAssigners: [KafkaJS.PartitionAssigners.cooperativeSticky],
    },
    rebalance_cb: async (event: { code: number }, partitions: { topic: string; partition: number }[]) => {
      const names = partitions.map((p) => `${p.topic}/${p.partition}`);
      if (event.code === ASSIGN_PARTITIONS) {
        names.forEach((name) => owned.add(name));
        onOwnedChanged([...owned]);
        if (names.length > 0) report('REBALANCE', `${clientId} got ${names.join(', ')}`);
        else if (owned.size === 0) report('REBALANCE', `${clientId} joined, but no partition is free right now`);
        return;
      }
      if (!stopping) await commit(); // last chance to save our progress before the next owner starts
      for (const { topic, partition } of partitions) {
        tracker.forget(topic, partition);
        service.onPartitionLost?.(topic, partition);
      }
      names.forEach((name) => owned.delete(name));
      onOwnedChanged([...owned]);
      if (names.length > 0) report('REBALANCE', `${clientId} gave up ${names.join(', ')}`);
    },
  });

  await consumer.connect();
  await consumer.subscribe({ topics: service.topics });
  await consumer.run({
    eachMessage: ({ topic, partition, message }) => {
      currentEvent = (async () => {
        if (stopping) return; // not marked as done, so the next owner will read it
        let value: unknown;
        try {
          value = JSON.parse(message.value!.toString());
        } catch {
          // A broken event would fail forever and block its partition, so we skip it.
          report('KAFKA', `${clientId} skipped a broken event at ${topic}/${partition} offset ${message.offset}`);
          tracker.markDone(topic, partition, message.offset);
          return;
        }
        // If this throws, the client library reads the same event again.
        await service.onEvent(value, { topic, partition, offset: Number(message.offset) });
        tracker.markDone(topic, partition, message.offset); // only now it is safe to commit
      })();
      return currentEvent;
    },
  });
  const commitTimer = setInterval(commit, config.commitIntervalMs);

  /** Clean stop: finish the current event, commit, then tell Kafka that we leave. */
  return async function stop() {
    stopping = true;
    clearInterval(commitTimer);
    await currentEvent.catch(() => {});
    await commit();
    await consumer.disconnect();
    await service.close?.();
  };
}

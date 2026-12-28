// Asks Kafka for the real numbers: offsets, group states, partition leaders and copies.
import { KafkaJS } from '@confluentinc/kafka-javascript';
import { createKafka } from './kafka.ts';
import { calculateLag } from './lag.ts';
import type { PartitionRow, TopicView } from './types.ts';

const STATE_NAMES: Record<number, string> = {
  [KafkaJS.ConsumerGroupStates.PREPARING_REBALANCE]: 'PreparingRebalance',
  [KafkaJS.ConsumerGroupStates.COMPLETING_REBALANCE]: 'CompletingRebalance',
  [KafkaJS.ConsumerGroupStates.STABLE]: 'Stable',
  [KafkaJS.ConsumerGroupStates.DEAD]: 'Dead',
  [KafkaJS.ConsumerGroupStates.EMPTY]: 'Empty',
};

// Short, so a dead broker does not freeze the dashboard for long.
const TIMEOUT_MS = 2000;

export class KafkaMonitor {
  private readonly admin: KafkaJS.Admin;
  private readonly readers = new Map<string, Promise<KafkaJS.Consumer>>();

  constructor(admin: KafkaJS.Admin) {
    this.admin = admin;
  }

  /** Like `kafka-consumer-groups.sh --describe`: one row per partition. */
  async partitionRows(groupId: string, topics: string[], ownerOf: (name: string) => string | null): Promise<PartitionRow[]> {
    // Committed first, latest second. The other way round, lag could look negative.
    const committed = await this.committedOffsets(groupId, topics);
    const rows = await Promise.all(topics.map(async (topic) =>
      (await this.latestOffsets(topic)).map(({ partition, high, low }): PartitionRow => {
        const name = `${topic}/${partition}`;
        const latest = Number(high);
        const earliest = Number(low);
        return {
          topic,
          partition,
          earliest,
          latest,
          committed: committed.get(name) ?? null,
          lag: calculateLag(latest, earliest, committed.get(name) ?? null),
          owner: ownerOf(name),
        };
      }),
    ));
    return rows.flat().sort((a, b) => a.topic.localeCompare(b.topic) || a.partition - b.partition);
  }

  /**
   * Reads the bookmarks of a group. The reader never subscribes, so it does not join the group
   * and never causes a rebalance.
   * We do not use admin.fetchOffsets() or admin.describeGroups(): in version 1.11.1 of the client
   * both crash the whole Node.js process when the group coordinator is not ready, for example
   * on a brand-new broker.
   */
  private async committedOffsets(groupId: string, topics: string[]): Promise<Map<string, number>> {
    let reader = this.readers.get(groupId);
    if (!reader) {
      reader = this.connectReader(groupId);
      this.readers.set(groupId, reader);
    }
    const partitions = await Promise.all(topics.map(async (topic) =>
      (await this.latestOffsets(topic)).map(({ partition }) => ({ topic, partition }))));
    const offsets = await (await reader).committed(partitions.flat(), TIMEOUT_MS);
    return new Map(offsets
      .filter((p) => Number(p.offset) >= 0) // no number = this group never committed here
      .map((p) => [`${p.topic}/${p.partition}`, Number(p.offset)]));
  }

  private latestOffsets(topic: string) {
    return this.admin.fetchTopicOffsets(topic, {
      timeout: TIMEOUT_MS,
      isolationLevel: KafkaJS.IsolationLevel.READ_UNCOMMITTED,
    });
  }

  private async connectReader(groupId: string) {
    const reader = createKafka('offset-reader').consumer({ kafkaJS: { groupId, autoCommit: false } });
    await reader.connect();
    return reader;
  }

  /** Call this when a group is no longer watched. */
  async forgetGroup(groupId: string) {
    const reader = this.readers.get(groupId);
    this.readers.delete(groupId);
    await (await reader)?.disconnect();
  }

  async close() {
    await Promise.all([...this.readers.keys()].map((groupId) => this.forgetGroup(groupId)));
  }

  /** The state of every group, in Kafka's own words. */
  async groupStates(): Promise<Map<string, string>> {
    const { groups } = await this.admin.listGroups({ timeout: TIMEOUT_MS });
    return new Map(groups.map((group) => [group.groupId, STATE_NAMES[group.state] ?? 'Unknown']));
  }

  async topics(names: string[]): Promise<TopicView[]> {
    const topics = await this.admin.fetchTopicMetadata({ topics: names, timeout: TIMEOUT_MS });
    return topics.map(({ name, partitions }) => ({
      name,
      partitions: partitions.map((p) => ({ partition: p.partitionId, leader: p.leader, replicas: p.replicas, isr: p.isr })),
    }));
  }
}

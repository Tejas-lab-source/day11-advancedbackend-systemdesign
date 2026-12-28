// Asks Kafka for the real numbers: offsets, group members and partition owners.
import { KafkaJS } from '@confluentinc/kafka-javascript';
import { calculateLag } from './lag.ts';
import type { PartitionRow, TopicView } from './types.ts';

const STATE_NAMES: Record<number, string> = {
  [KafkaJS.ConsumerGroupStates.PREPARING_REBALANCE]: 'PreparingRebalance',
  [KafkaJS.ConsumerGroupStates.COMPLETING_REBALANCE]: 'CompletingRebalance',
  [KafkaJS.ConsumerGroupStates.STABLE]: 'Stable',
  [KafkaJS.ConsumerGroupStates.DEAD]: 'Dead',
  [KafkaJS.ConsumerGroupStates.EMPTY]: 'Empty',
};

export interface GroupInfo {
  state: string;
  members: { clientId: string; partitions: string[] }[];
}

export class KafkaMonitor {
  private readonly admin: KafkaJS.Admin;

  constructor(admin: KafkaJS.Admin) {
    this.admin = admin;
  }

  /** Like `kafka-consumer-groups.sh --describe`: one row per partition. */
  async partitionRows(groupId: string, topics: string[], members: GroupInfo['members']): Promise<PartitionRow[]> {
    // Committed first, latest second. The other way round, lag could look negative.
    const committedByTopic = await this.admin.fetchOffsets({ groupId, topics });
    const committed = new Map<string, number>();
    for (const { topic, partitions } of committedByTopic) {
      for (const p of partitions) if (Number(p.offset) >= 0) committed.set(`${topic}/${p.partition}`, Number(p.offset));
    }
    const rows = await Promise.all(topics.map(async (topic) =>
      (await this.admin.fetchTopicOffsets(topic)).map(({ partition, high, low }): PartitionRow => {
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
          owner: members.find((member) => member.partitions.includes(name))?.clientId ?? null,
        };
      }),
    ));
    return rows.flat().sort((a, b) => a.topic.localeCompare(b.topic) || a.partition - b.partition);
  }

  async groupInfo(groupId: string): Promise<GroupInfo> {
    const { groups } = await this.admin.describeGroups([groupId]);
    const group = groups[0];
    return {
      state: STATE_NAMES[group?.state ?? 0] ?? 'Unknown',
      members: (group?.members ?? []).map((member) => ({
        clientId: member.clientId,
        partitions: member.assignment.topicPartitions.map((p) => `${p.topic}/${p.partition}`).sort(),
      })),
    };
  }

  async topics(names: string[]): Promise<TopicView[]> {
    const topics = await this.admin.fetchTopicMetadata({ topics: names });
    return topics.map(({ name, partitions }) => ({
      name,
      partitions: partitions.map((p) => ({ partition: p.partitionId, leader: p.leader, replicas: p.replicas, isr: p.isr })),
    }));
  }
}

// Collects everything the dashboard shows into one object, once per second.
import { config } from './config.ts';
import { type ConsumerManager, groupIdOf } from './consumerManager.ts';
import { totalLag } from './lag.ts';
import { errorText, log } from './log.ts';
import type { KafkaMonitor } from './monitor.ts';
import type { NewsProducer } from './producer.ts';
import type {
  Category, ConsumerView, DashboardState, EnrichedArticle, GroupView, ReplayProgress, Role, TrendingUpdate, WorkerMessage,
} from './types.ts';

const HISTORY_LENGTH = 120; // 2 minutes
const FEED_LENGTH = 7;
const REMEMBERED_IDS = 20_000;
// Below this lag we say "caught up". It is not 0, because commits happen once per second.
const REPLAY_CAUGHT_UP_LAG = 60;

export class Dashboard {
  state: DashboardState;
  replayGroupId: string | null = null;
  private replayProgress: ReplayProgress | null = null;
  private readonly seenIds = new Set<string>();
  private newestArticle: EnrichedArticle | null = null;
  private readonly trendingByCategory = new Map<Category, TrendingUpdate>();
  private readonly manager: ConsumerManager;
  private readonly monitor: KafkaMonitor;
  private readonly producer: NewsProducer;

  constructor(manager: ConsumerManager, monitor: KafkaMonitor, producer: NewsProducer) {
    this.manager = manager;
    this.monitor = monitor;
    this.producer = producer;
    this.state = {
      time: Date.now(),
      kafkaUp: false,
      producer: { running: false, perSecond: config.newsPerSecond, sent: 0 },
      topics: [],
      groups: [],
      replay: null,
      lagHistory: [],
      feed: { sample: [], delivered: 0, duplicates: 0 },
      trending: [],
      trendingWindowMs: config.trendingWindowMs,
      events: [],
    };
    manager.on('message', (message) => this.onWorkerMessage(message));
    manager.on('event', (tag, text) => this.addEvent(tag, text));
  }

  addEvent(tag: string, text: string) {
    this.state.events = [{ time: Date.now(), tag, text }, ...this.state.events].slice(0, 30);
  }

  startReplay(groupId: string | null) {
    this.replayGroupId = groupId;
    this.replayProgress = null;
    this.state.replay = null;
  }

  private onWorkerMessage(message: WorkerMessage) {
    if (message.type === 'event') this.addEvent(message.tag, message.text);
    if (message.type === 'article') this.onArticle(message.article);
    if (message.type === 'trending') this.trendingByCategory.set(message.update.category, message.update);
    if (message.type === 'replay' && message.progress.groupId === this.replayGroupId) {
      this.replayProgress = { ...message.progress, caughtUpAfterMs: this.replayProgress?.caughtUpAfterMs ?? null };
    }
  }

  /** At-least-once delivery means an article can arrive twice. The id lets us skip the second one. */
  private onArticle(article: EnrichedArticle) {
    const { feed } = this.state;
    if (this.seenIds.has(article.id)) {
      feed.duplicates++;
      if (feed.duplicates === 1 || feed.duplicates % 10 === 0) {
        const text = `article ${article.id} arrived twice and was skipped (${feed.duplicates} so far)`;
        log('DUPLICATE', text);
        this.addEvent('DUPLICATE', text);
      }
      return;
    }
    this.seenIds.add(article.id);
    if (this.seenIds.size > REMEMBERED_IDS) this.seenIds.delete(this.seenIds.values().next().value!);
    feed.delivered++;
    this.newestArticle = article;
  }

  async refresh() {
    try {
      const roles: [Role, string, string[]][] = [
        ['enrichment', groupIdOf('enrichment'), [config.topics.raw]],
        ['trending', groupIdOf('trending'), [config.topics.enriched]],
        ['live-feed', groupIdOf('live-feed'), [config.topics.enriched, config.topics.trending]],
      ];
      if (this.replayGroupId) roles.push(['replay', this.replayGroupId, [config.topics.raw]]);
      const [groups, topics] = await Promise.all([
        Promise.all(roles.map(([role, groupId, names]) => this.groupView(role, groupId, names))),
        this.monitor.topics(Object.values(config.topics)),
      ]);
      this.state.groups = groups;
      this.state.topics = topics;
      this.state.lagHistory = [...this.state.lagHistory, { time: Date.now(), lag: groups[0]!.lag }].slice(-HISTORY_LENGTH);
      this.checkReplay(groups.find((group) => group.role === 'replay'));
      this.state.kafkaUp = true;
    } catch (error) {
      if (this.state.kafkaUp) this.addEvent('KAFKA', `Kafka does not answer: ${errorText(error)}`);
      log('KAFKA', `could not read offsets: ${errorText(error)}`);
      this.state.kafkaUp = false;
    }
    this.state.time = Date.now();
    this.state.producer = { running: this.producer.running, perSecond: config.newsPerSecond, sent: this.producer.sent };
    this.state.replay = this.replayProgress;
    this.state.trending = this.topTags(6);
    // The real stream is too fast to read, so the screen shows one article per second.
    if (this.newestArticle) {
      this.state.feed.sample = [this.newestArticle, ...this.state.feed.sample].slice(0, FEED_LENGTH);
      this.newestArticle = null;
    }
  }

  private async groupView(role: Role, groupId: string, topics: string[]): Promise<GroupView> {
    const { state, members } = await this.monitor.groupInfo(groupId);
    const rows = await this.monitor.partitionRows(groupId, topics, members);
    const managed = this.manager.inGroup(groupId);
    const partitionsOf = (id: string) => members.find((member) => member.clientId === id)?.partitions ?? [];
    const consumers: ConsumerView[] = [
      ...managed.map(({ id, child, status }) => ({ id, pid: child.pid ?? null, status, partitions: partitionsOf(id) })),
      // Kafka still counts these as members, but their process no longer exists.
      ...members
        .filter((member) => !managed.some(({ id }) => id === member.clientId))
        .map((member) => ({ id: member.clientId, pid: null, status: 'ghost' as const, partitions: member.partitions })),
    ];
    return { groupId, role, state, lag: totalLag(rows), rows, consumers };
  }

  private checkReplay(group: GroupView | undefined) {
    const progress = this.replayProgress;
    if (!group || !progress || progress.caughtUpAfterMs !== null || group.lag > REPLAY_CAUGHT_UP_LAG) return;
    progress.caughtUpAfterMs = Date.now() - progress.startedAt;
    const seconds = (progress.caughtUpAfterMs / 1000).toFixed(1);
    const text = `${group.groupId} caught up: read ${progress.processed} old articles in ${seconds} s. Other groups were not touched`;
    log('REPLAY', text);
    this.addEvent('REPLAY', text);
  }

  private topTags(limit: number) {
    return [...this.trendingByCategory.values()]
      .flatMap(({ category, counts }) => Object.entries(counts).map(([tag, count]) => ({ tag, category, count })))
      .sort((a, b) => b.count - a.count || a.tag.localeCompare(b.tag))
      .slice(0, limit);
  }
}

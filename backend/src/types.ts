// Shapes shared by the backend and the dashboard.

export type Category = 'technology' | 'food' | 'business' | 'sports' | 'science' | 'travel';
export type Sentiment = 'positive' | 'neutral' | 'negative';

/** One event in the raw-news topic. */
export interface RawArticle {
  id: string;
  category: Category;
  headline: string;
  source: string;
  publishedAt: number;
  simulated: true;
}

/** One event in the enriched-news topic. */
export interface EnrichedArticle extends RawArticle {
  tags: string[];
  sentiment: Sentiment;
  enrichedBy: string;
}

/** One event in the trending topic: the tag counts of one category. */
export interface TrendingUpdate {
  category: Category;
  counts: Record<string, number>;
  windowMs: number;
}

export type Role = 'enrichment' | 'trending' | 'live-feed' | 'replay';

/** "ghost" = the process died without a goodbye, and Kafka still waits for its heartbeat. */
export type ConsumerStatus = 'starting' | 'running' | 'stopping' | 'ghost';

export interface ConsumerView {
  id: string;
  pid: number | null;
  status: ConsumerStatus;
  partitions: string[]; // for example ["raw-news/0"], as assigned by Kafka
}

export interface PartitionRow {
  topic: string;
  partition: number;
  earliest: number;
  latest: number; // offset the next new event will get
  committed: number | null; // offset the group will read next; null = nothing committed yet
  lag: number;
  owner: string | null;
}

export interface GroupView {
  groupId: string;
  role: Role;
  state: string; // Kafka's own word: Stable, PreparingRebalance, Empty...
  lag: number;
  rows: PartitionRow[];
  consumers: ConsumerView[];
}

export interface ReplayProgress {
  groupId: string;
  firstOffsets: Record<string, number>; // partition -> first offset this group received
  processed: number;
  byCategory: Record<string, number>;
  startedAt: number;
  caughtUpAfterMs: number | null;
}

export interface TopicView {
  name: string;
  partitions: { partition: number; leader: number; replicas: number[]; isr: number[] }[];
}

export interface LogEvent {
  time: number;
  tag: string;
  text: string;
}

/** Everything the dashboard shows. The server sends the whole object every second. */
export interface DashboardState {
  time: number;
  kafkaUp: boolean;
  producer: { running: boolean; perSecond: number; sent: number };
  topics: TopicView[];
  groups: GroupView[];
  replay: ReplayProgress | null;
  lagHistory: { time: number; lag: number }[]; // enrichment group only
  feed: { sample: EnrichedArticle[]; delivered: number; duplicates: number };
  trending: { tag: string; category: Category; count: number }[];
  trendingWindowMs: number;
  events: LogEvent[];
}

/** Messages a consumer process sends to the server process. */
export type WorkerMessage =
  | { type: 'ready' }
  | { type: 'event'; tag: string; text: string }
  | { type: 'partitions'; partitions: string[] } // everything this consumer owns now
  | { type: 'article'; article: EnrichedArticle }
  | { type: 'trending'; update: TrendingUpdate }
  | { type: 'replay'; progress: ReplayProgress };

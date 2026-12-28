import { useState } from 'react';
import { call, formatNumber, useDashboard } from './api.ts';
import { GroupCard } from './GroupCard.tsx';
import { LagChart } from './LagChart.tsx';
import { ReplayCard } from './ReplayCard.tsx';
import { EventLog, LiveFeed, Trending } from './SidePanels.tsx';

export function App() {
  const { state, connected } = useDashboard();
  const [error, setError] = useState<string | null>(null);
  const [theme, setTheme] = useState(() => (matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light'));
  document.documentElement.dataset.theme = theme;

  if (!state) return <p className="loading">Waiting for the server…</p>;

  const act = async (method: 'POST' | 'DELETE', path: string, body?: object) => setError(await call(method, path, body));
  const [enrichment, trending, liveFeed, replay] = state.groups;
  const problem = !connected ? 'Connection to the server is lost. Trying again…' : !state.kafkaUp ? 'A Kafka broker does not answer. Offsets and lag below may be a few seconds old' : error;

  return (
    <div className="page">
      <header>
        <h1>Real-Time News Pipeline</h1>
        <span className="badge">Simulated data</span>
        <span className="flow">
          producer → <b>raw-news</b> → enrichment → <b>enriched-news</b> → trending, live feed
        </span>
        <span className="spacer" />
        <span className="sent"><b>{formatNumber(state.producer.sent)}</b> sent, {state.producer.perSecond}/s</span>
        <button onClick={() => act('POST', '/producer', { running: !state.producer.running })}>
          {state.producer.running ? 'Pause producer' : 'Start producer'}
        </button>
        <button onClick={() => setTheme(theme === 'dark' ? 'light' : 'dark')}>{theme === 'dark' ? 'Light' : 'Dark'}</button>
      </header>
      {problem && <p className="problem" role="alert">⚠ {problem}</p>}

      <main>
        <div className="left">
          {enrichment && (
            <GroupCard group={enrichment} act={act} large>
              <LagChart points={state.lagHistory} />
            </GroupCard>
          )}
          <div className="small-cards">
            {trending && <GroupCard group={trending} act={act} />}
            {liveFeed && <GroupCard group={liveFeed} act={act} />}
            <ReplayCard group={replay} progress={state.replay} onReplay={() => act('POST', '/replay')} />
          </div>
          <Brokers topics={state.topics} />
        </div>
        <div className="right">
          <Trending tags={state.trending} windowMs={state.trendingWindowMs} />
          <LiveFeed feed={state.feed} />
          <EventLog events={state.events} />
        </div>
      </main>
    </div>
  );
}

/** Which broker leads each partition, and which brokers hold an up-to-date copy (ISR). */
function Brokers({ topics }: { topics: { name: string; partitions: { partition: number; leader: number; replicas: number[]; isr: number[] }[] }[] }) {
  const raw = topics.find((topic) => topic.name.endsWith('raw-news'));
  if (!raw) return null;
  return (
    <p className="brokers">
      <b>raw-news copies</b>
      {raw.partitions.map((p) => (
        <span key={p.partition}>
          P{p.partition}: leader {p.leader < 0 ? 'none' : `broker ${p.leader}`}, in sync {p.isr.length}/{p.replicas.length}
          {p.isr.length < p.replicas.length && ' ⚠'}
        </span>
      ))}
    </p>
  );
}

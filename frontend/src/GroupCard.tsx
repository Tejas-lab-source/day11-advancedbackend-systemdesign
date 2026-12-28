import type { ReactNode } from 'react';
import type { ConsumerView, GroupView, PartitionRow } from '../../backend/src/types.ts';
import { formatNumber } from './api.ts';

const READS: Record<string, string> = {
  enrichment: 'adds tags and sentiment',
  trending: 'counts tags in a time window',
  'live-feed': 'sends articles to this page',
};

interface Props {
  group: GroupView;
  act: (method: 'POST' | 'DELETE', path: string) => void;
  large?: boolean;
  children?: ReactNode; // the lag chart
}

export function GroupCard({ group, act, large, children }: Props) {
  const addButton = (
    <button className="primary" onClick={() => act('POST', `/groups/${group.role}/consumers`)}>+ Add consumer</button>
  );
  return (
    <section className={large ? 'card large' : 'card'}>
      <div className="card-head">
        <div>
          <h2>{group.role}</h2>
          <p className="muted">{READS[group.role]}</p>
        </div>
        <GroupState state={group.state} />
        {large && addButton}
      </div>
      <div className="headline">
        <div className="lag">
          <strong>{formatNumber(group.lag)}</strong>
          <span>events of lag</span>
        </div>
        {large ? children : addButton}
      </div>
      <div className="details">
        <PartitionTable rows={group.rows} showOwner={large} />
        <ul className="consumers">
          {group.consumers.map((consumer) => (
            <Consumer key={consumer.id} consumer={consumer} act={act} large={large} />
          ))}
          {group.consumers.length === 0 && <li className="muted">No consumer: nobody reads, lag only grows</li>}
        </ul>
      </div>
    </section>
  );
}

export function GroupState({ state }: { state: string }) {
  const stable = state === 'Stable';
  return <span className={stable ? 'pill good' : 'pill warn'}>{stable ? '✓ Stable' : state.includes('Rebalance') ? '↻ Rebalancing' : state}</span>;
}

const shortName = (topicPartition: string) => {
  const [topic, partition] = topicPartition.split('/');
  return topic!.endsWith('trending') ? 'T0' : `P${partition}`;
};

export function PartitionTable({ rows, showOwner }: { rows: PartitionRow[]; showOwner?: boolean }) {
  return (
    <table>
      <thead>
        <tr>
          <th>Partition</th><th>{showOwner ? 'Latest offset' : 'Latest'}</th><th>{showOwner ? 'Committed offset' : 'Committed'}</th><th>Lag</th>{showOwner && <th className="text">Owner</th>}
        </tr>
      </thead>
      <tbody>
        {rows.map((row) => (
          <tr key={`${row.topic}/${row.partition}`}>
            <td>{showOwner ? `${row.topic} P${row.partition}` : shortName(`${row.topic}/${row.partition}`)}</td>
            <td>{formatNumber(row.latest)}</td>
            <td>{row.committed === null ? 'none' : formatNumber(row.committed)}</td>
            <td className="strong">{formatNumber(row.lag)}</td>
            {showOwner && <td className="text">{row.owner ?? 'nobody'}</td>}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function Consumer({ consumer, act, large }: { consumer: ConsumerView; act: Props['act']; large?: boolean }) {
  const { id, status, partitions } = consumer;
  const running = status === 'running';
  const idle = running && partitions.length === 0;
  const text =
    status === 'ghost' ? '✕ dead, Kafka still waits for it'
    : !running ? `${status}…`
    : idle ? '○ idle, no partition left'
    : `● ${partitions.map(shortName).join(', ')}`;
  return (
    <li className={status === 'ghost' ? 'dead' : idle ? 'idle' : ''}>
      <span className="name">{id}</span>
      <span className="does">{text}</span>
      {running && (
        <span className="actions">
          <button onClick={() => act('DELETE', `/consumers/${id}?mode=stop`)}>Stop</button>
          {large && (
            <button title="Kill the process without a goodbye" onClick={() => act('DELETE', `/consumers/${id}?mode=crash`)}>Crash</button>
          )}
        </span>
      )}
    </li>
  );
}

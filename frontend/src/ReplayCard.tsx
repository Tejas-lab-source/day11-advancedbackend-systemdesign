import type { GroupView, ReplayProgress } from '../../backend/src/types.ts';
import { formatNumber } from './api.ts';
import { PartitionTable } from './GroupCard.tsx';

interface Props {
  group: GroupView | undefined;
  progress: ReplayProgress | null;
  onReplay: () => void;
}

export function ReplayCard({ group, progress, onReplay }: Props) {
  const firstOffsets = progress ? Object.entries(progress.firstOffsets) : [];
  return (
    <section className="card">
      <div className="card-head">
        <div>
          <h2>replay</h2>
          <p className="muted">{group ? `new group ${group.groupId}` : 'a new group reads everything again'}</p>
        </div>
        <button className="primary" onClick={onReplay}>⟲ Replay from start</button>
      </div>
      {group ? (
        <>
          <div className="headline">
            <div className="lag">
              <strong>{formatNumber(group.lag)}</strong>
              <span>events of lag</span>
            </div>
          </div>
          <PartitionTable rows={group.rows} />
          <p className="result">
            Read <b>{formatNumber(progress?.processed ?? 0)}</b> articles
            {progress?.caughtUpAfterMs != null && <>, caught up in <b>{(progress.caughtUpAfterMs / 1000).toFixed(1)} s</b></>}
            {firstOffsets.length > 0 && <><br />First offsets: {firstOffsets.map(([partition, offset]) => `P${partition}=${offset}`).join('  ')}</>}
          </p>
        </>
      ) : (
        <p className="empty">
          Kafka keeps events after they are read. A new group has no bookmark, so it can start at the oldest event. The other groups keep their own bookmarks.
        </p>
      )}
    </section>
  );
}

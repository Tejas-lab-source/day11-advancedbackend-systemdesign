import type { PartitionRow } from './types.ts';

/** lag = latest offset - committed offset: how many events the group still has to finish. */
export function calculateLag(latest: number, earliest: number, committed: number | null): number {
  // Without a commit the group starts at the earliest event. It also jumps there when
  // retention already deleted the events it wanted to read.
  const position = Math.max(committed ?? earliest, earliest);
  return Math.max(0, latest - position);
}

export function totalLag(rows: PartitionRow[]): number {
  return rows.reduce((sum, row) => sum + row.lag, 0);
}

export interface CommitOffset {
  topic: string;
  partition: number;
  offset: string;
}

/** Remembers which events are fully processed but not yet committed. */
export class OffsetTracker {
  private readonly next = new Map<string, CommitOffset>();

  /** Call this AFTER the work for an event is done. */
  markDone(topic: string, partition: number, offset: string) {
    // Kafka stores "the next offset to read", so we commit last processed offset + 1.
    const nextOffset = (BigInt(offset) + 1n).toString();
    this.next.set(`${topic}/${partition}`, { topic, partition, offset: nextOffset });
  }

  uncommitted(): CommitOffset[] {
    return [...this.next.values()];
  }

  /** Forget what was committed, but keep anything that moved forward in the meantime. */
  markCommitted(offsets: CommitOffset[]) {
    for (const done of offsets) {
      const key = `${done.topic}/${done.partition}`;
      if (this.next.get(key)?.offset === done.offset) this.next.delete(key);
    }
  }

  /** The partition now belongs to another consumer. Committing it later could move that consumer back. */
  forget(topic: string, partition: number) {
    this.next.delete(`${topic}/${partition}`);
  }
}

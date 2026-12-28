// Starts and stops consumers. Every consumer is its own OS process, so a crash here is a real crash.
import { type ChildProcess, fork } from 'node:child_process';
import { EventEmitter } from 'node:events';
import { fileURLToPath } from 'node:url';
import { config } from './config.ts';
import { log } from './log.ts';
import type { ConsumerStatus, Role, WorkerMessage } from './types.ts';

const WORKER_FILE = fileURLToPath(new URL('./worker.ts', import.meta.url));
const STOP_TIMEOUT_MS = 8000;

export interface ManagedConsumer {
  id: string;
  role: Role;
  groupId: string;
  status: ConsumerStatus;
  partitions: string[];
  child: ChildProcess;
}

export const groupIdOf = (role: Role) => `${config.prefix}${role}`;

/** Emits: 'message' (WorkerMessage) and 'event' (tag, text). */
export class ConsumerManager extends EventEmitter<{
  message: [WorkerMessage];
  event: [tag: string, text: string];
}> {
  readonly consumers = new Map<string, ManagedConsumer>();
  private counter: Partial<Record<Role, number>> = {};

  inGroup(groupId: string) {
    return [...this.consumers.values()].filter((consumer) => consumer.groupId === groupId);
  }

  aliveInGroup(groupId: string) {
    return this.inGroup(groupId).filter((consumer) => consumer.status !== 'ghost');
  }

  ownerOf(groupId: string, partition: string) {
    return this.inGroup(groupId).find((consumer) => consumer.partitions.includes(partition))?.id ?? null;
  }

  add(role: Role, groupId = groupIdOf(role)): ManagedConsumer {
    const number = (this.counter[role] = (this.counter[role] ?? 0) + 1);
    const id = `${role}-${number}`;
    const child = fork(WORKER_FILE, [role, id, groupId]);
    const consumer: ManagedConsumer = { id, role, groupId, status: 'starting', partitions: [], child };
    this.consumers.set(id, consumer);

    child.on('message', (message: WorkerMessage) => {
      if (message.type === 'ready' && consumer.status === 'starting') consumer.status = 'running';
      if (message.type === 'partitions') {
        consumer.partitions = message.partitions;
        this.takeFromGhosts(consumer);
      }
      this.emit('message', message);
    });
    child.on('exit', (code, signal) => {
      this.story('CONSUMER', `${id} process ended (${signal ?? `exit code ${code}`})`);
      if (consumer.status === 'stopping') {
        this.consumers.delete(id);
        return;
      }
      // It died without a goodbye: Kafka keeps its partitions reserved until the session timeout.
      consumer.status = 'ghost';
      setTimeout(() => this.consumers.delete(id), config.sessionTimeoutMs + 1000).unref();
    });
    this.story('CONSUMER', `${id} started in group "${groupId}" (process ${child.pid})`);
    return consumer;
  }

  /** Clean stop: the consumer commits and says goodbye, so Kafka rebalances at once. */
  async stop(id: string) {
    const consumer = this.consumers.get(id);
    if (!consumer || consumer.status === 'ghost') return;
    consumer.status = 'stopping';
    this.story('CONSUMER', `${id} is asked to stop: it commits and leaves the group`);
    const ended = new Promise((resolve) => consumer.child.once('exit', resolve));
    if (consumer.child.connected) consumer.child.send('stop');
    const timer = setTimeout(() => consumer.child.kill('SIGKILL'), STOP_TIMEOUT_MS);
    await ended;
    clearTimeout(timer);
  }

  /** Crash: no commit and no goodbye. Kafka only notices when the session timeout is over. */
  async crash(id: string) {
    const consumer = this.consumers.get(id);
    if (!consumer || consumer.status === 'ghost') return;
    this.story('CONSUMER', `${id} is killed: no commit, no goodbye. Kafka waits ${config.sessionTimeoutMs / 1000} s before it reacts`);
    const ended = new Promise((resolve) => consumer.child.once('exit', resolve));
    consumer.child.kill('SIGKILL');
    await ended;
  }

  async stopAll() {
    await Promise.all([...this.consumers.keys()].map((id) => this.stop(id)));
  }

  /** When Kafka gives a partition to a new owner, the dead consumer has lost it. */
  private takeFromGhosts(newOwner: ManagedConsumer) {
    for (const ghost of this.inGroup(newOwner.groupId)) {
      if (ghost.status !== 'ghost' || ghost.partitions.length === 0) continue;
      ghost.partitions = ghost.partitions.filter((name) => !newOwner.partitions.includes(name));
      if (ghost.partitions.length === 0) this.consumers.delete(ghost.id);
    }
  }

  private story(tag: string, text: string) {
    log(tag, text);
    this.emit('event', tag, text);
  }
}

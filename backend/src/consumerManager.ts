// Starts and stops consumers. Every consumer is its own OS process, so a crash here is a real crash.
import { type ChildProcess, fork } from 'node:child_process';
import { EventEmitter } from 'node:events';
import { fileURLToPath } from 'node:url';
import { config } from './config.ts';
import { log } from './log.ts';
import type { Role, WorkerMessage } from './types.ts';

const WORKER_FILE = fileURLToPath(new URL('./worker.ts', import.meta.url));
const STOP_TIMEOUT_MS = 8000;

export interface ManagedConsumer {
  id: string;
  role: Role;
  groupId: string;
  status: 'starting' | 'running' | 'stopping';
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

  add(role: Role, groupId = groupIdOf(role)): ManagedConsumer {
    const number = (this.counter[role] = (this.counter[role] ?? 0) + 1);
    const id = `${role}-${number}`;
    const child = fork(WORKER_FILE, [role, id, groupId]);
    const consumer: ManagedConsumer = { id, role, groupId, status: 'starting', child };
    this.consumers.set(id, consumer);

    child.on('message', (message: WorkerMessage) => {
      if (message.type === 'ready' && consumer.status === 'starting') consumer.status = 'running';
      this.emit('message', message);
    });
    child.on('exit', (code, signal) => {
      this.consumers.delete(id);
      this.story('CONSUMER', `${id} process ended (${signal ?? `exit code ${code}`})`);
    });
    this.story('CONSUMER', `${id} started in group "${groupId}" (process ${child.pid})`);
    return consumer;
  }

  /** Clean stop: the consumer commits and says goodbye, so Kafka rebalances at once. */
  async stop(id: string) {
    const consumer = this.consumers.get(id);
    if (!consumer) return;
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
    if (!consumer) return;
    this.story('CONSUMER', `${id} is killed: no commit, no goodbye. Kafka waits ${config.sessionTimeoutMs / 1000} s before it reacts`);
    const ended = new Promise((resolve) => consumer.child.once('exit', resolve));
    consumer.child.kill('SIGKILL');
    await ended;
  }

  async stopAll() {
    await Promise.all([...this.consumers.keys()].map((id) => this.stop(id)));
  }

  private story(tag: string, text: string) {
    log(tag, text);
    this.emit('event', tag, text);
  }
}

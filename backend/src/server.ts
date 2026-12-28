// The main process: HTTP API, dashboard stream, producer and the consumer manager.
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import express, { type Response } from 'express';
import { config } from './config.ts';
import { ConsumerManager, groupIdOf } from './consumerManager.ts';
import { Dashboard } from './dashboard.ts';
import { connectAdmin } from './kafka.ts';
import { errorText, log } from './log.ts';
import { KafkaMonitor } from './monitor.ts';
import { NewsProducer } from './producer.ts';
import type { Role } from './types.ts';

const STREAM_ROLES: Role[] = ['enrichment', 'trending', 'live-feed'];

const admin = await connectAdmin('dashboard-admin');
const manager = new ConsumerManager();
const producer = new NewsProducer();
const monitor = new KafkaMonitor(admin);
const dashboard = new Dashboard(manager, monitor, producer);
const browsers = new Set<Response>();

const app = express();
app.use(express.json());

app.get('/health', (_req, res) => {
  const { kafkaUp } = dashboard.state;
  res.status(kafkaUp ? 200 : 503).json({ status: kafkaUp ? 'ok' : 'kafka not reachable' });
});

app.get('/api/state', (_req, res) => {
  res.json(dashboard.state);
});

// Server-Sent Events: a normal HTTP response that stays open and only sends from server to browser.
app.get('/api/stream', (req, res) => {
  res.set({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' });
  res.write(`data: ${JSON.stringify(dashboard.state)}\n\n`);
  browsers.add(res);
  req.on('close', () => browsers.delete(res));
});

app.post('/api/producer', (req, res) => {
  if (req.body?.running) producer.start();
  else producer.pause();
  dashboard.addEvent('PRODUCER', producer.running ? 'started' : 'paused');
  res.json({ running: producer.running });
});

app.post('/api/groups/:role/consumers', (req, res) => {
  const role = STREAM_ROLES.find((name) => name === req.params.role);
  if (!role) return void res.status(404).json({ error: 'Unknown group' });
  if (manager.aliveInGroup(groupIdOf(role)).length >= config.maxConsumersPerGroup) {
    return void res.status(409).json({ error: `This demo allows ${config.maxConsumersPerGroup} consumers per group` });
  }
  res.status(201).json({ id: manager.add(role).id });
});

// mode=stop is a clean goodbye, mode=crash kills the process.
app.delete('/api/consumers/:id', async (req, res) => {
  const { id } = req.params;
  const consumer = manager.consumers.get(id);
  if (!consumer || consumer.status === 'ghost') return void res.status(404).json({ error: 'Unknown consumer' });
  if (req.query.mode === 'crash') await manager.crash(id);
  else await manager.stop(id);
  res.json({ id });
});

let replayBusy = false;

async function removeReplay() {
  const groupId = dashboard.replayGroupId;
  if (!groupId) return;
  await Promise.all(manager.inGroup(groupId).map(({ id }) => manager.stop(id)));
  dashboard.startReplay(null);
  await monitor.forgetGroup(groupId);
  // Only the bookmark of this group is deleted. The events stay in the topic.
  await admin.deleteGroups([groupId]).catch((error) => log('REPLAY', `could not delete ${groupId}: ${errorText(error)}`));
}

app.post('/api/replay', async (_req, res) => {
  if (replayBusy) return void res.status(409).json({ error: 'A replay is already being started' });
  replayBusy = true;
  try {
    await removeReplay();
    // A name Kafka has never seen = no committed offsets = start at the oldest event.
    const groupId = `${config.prefix}replay-${new Date().toISOString().slice(11, 19).replaceAll(':', '')}`;
    dashboard.startReplay(groupId);
    manager.add('replay', groupId);
    res.status(201).json({ groupId });
  } finally {
    replayBusy = false;
  }
});

// After "npm run build" the backend also serves the dashboard, so one port is enough.
const webFolder = fileURLToPath(new URL('../../frontend/dist', import.meta.url));
if (existsSync(webFolder)) app.use(express.static(webFolder));

async function refreshForever() {
  let ticks = 0;
  for (;;) {
    const started = Date.now();
    await dashboard.refresh();
    const data = `data: ${JSON.stringify(dashboard.state)}\n\n`;
    for (const browser of browsers) browser.write(data);
    if (ticks++ % 5 === 0 && dashboard.state.kafkaUp) {
      log('LAG', dashboard.state.groups.map((group) => `${group.groupId}=${group.lag}`).join('  '));
    }
    await new Promise((resolve) => setTimeout(resolve, Math.max(100, 1000 - (Date.now() - started))));
  }
}

await producer.connect();
for (const role of ['enrichment', 'enrichment', 'enrichment', 'trending', 'live-feed'] as Role[]) manager.add(role);
producer.start();
void refreshForever();
app.listen(config.port, () => log('SERVER', `dashboard is ready on http://localhost:${config.port}`));

let shuttingDown = false;
async function shutdown() {
  if (shuttingDown) return;
  shuttingDown = true;
  log('SERVER', 'shutting down: every consumer commits and leaves its group');
  await producer.stop().catch(() => {});
  await manager.stopAll();
  process.exit(0);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

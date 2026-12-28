// The failure demo as one command. The app must be running: it uses the same API as the dashboard buttons.
//   docker compose exec app node backend/scripts/demo.ts
// It exits with code 1 if Kafka does not behave as described, so CI runs it too.
import type { DashboardState, GroupView, Role } from '../src/types.ts';

const BASE_URL = process.env.APP_URL ?? 'http://localhost:3000';
const OUTAGE_SECONDS = 15;
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const say = (text: string) => console.log(`[DEMO] ${text}`);

async function call<T>(method: string, path: string): Promise<T> {
  const response = await fetch(BASE_URL + path, { method });
  if (!response.ok) throw new Error(`${method} ${path} -> ${response.status} ${await response.text()}`);
  return response.json() as Promise<T>;
}
const getState = () => call<DashboardState>('GET', '/api/state');
const group = (state: DashboardState, role: Role): GroupView => state.groups.find((g) => g.role === role)!;

function check(condition: boolean, text: string) {
  if (!condition) throw new Error(`CHECK FAILED: ${text}`);
  say(`OK: ${text}`);
}

/** Polls until the condition is true and returns how long it took. */
async function waitFor(text: string, condition: (state: DashboardState) => boolean, timeoutMs = 60_000) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    if (condition(await getState())) return ((Date.now() - started) / 1000).toFixed(1);
    await sleep(500);
  }
  throw new Error(`Timeout: ${text}`);
}

const printOwners = (g: GroupView) =>
  g.rows.forEach((row) => say(`  partition ${row.partition}: lag ${String(row.lag).padStart(4)}  owner ${row.owner ?? '-'}`));

async function run() {
  await waitFor('first numbers from Kafka', (s) => s.groups.length > 0);
  say('1. Everything healthy');
  // Someone may have clicked around before, so first go back to exactly 3 consumers.
  const alive = group(await getState(), 'enrichment').consumers.filter((c) => c.status !== 'ghost');
  for (const extra of alive.slice(3)) await call('DELETE', `/api/consumers/${extra.id}?mode=stop`);
  for (let i = alive.length; i < 3; i++) await call('POST', '/api/groups/enrichment/consumers');
  await waitFor('stable group with 3 consumers', (s) => {
    const g = group(s, 'enrichment');
    return g?.state === 'Stable' && g.consumers.length === 3 && g.rows.every((row) => row.owner) && g.lag < 35;
  });
  let enrichment = group(await getState(), 'enrichment');
  const healthyLag = enrichment.lag;
  printOwners(enrichment);

  const victim = enrichment.consumers[0]!.id;
  say(`2. Stopping ${victim}`);
  await call('DELETE', `/api/consumers/${victim}?mode=stop`);
  const rebalance = await waitFor('rebalance', (s) => {
    const g = group(s, 'enrichment');
    return g.state === 'Stable' && g.rows.every((row) => row.owner && row.owner !== victim);
  });
  say(`Rebalance finished ${rebalance} s after the consumer left`);
  for (let second = 0; second < OUTAGE_SECONDS; second += 3) {
    await sleep(3000);
    say(`  total lag: ${group(await getState(), 'enrichment').lag}`);
  }
  enrichment = group(await getState(), 'enrichment');
  printOwners(enrichment);
  const peakLag = enrichment.lag;
  check(peakLag > healthyLag + 30, `lag grew from ${healthyLag} to ${peakLag}`);

  say('3. Adding a new consumer');
  const added = await call<{ id: string }>('POST', '/api/groups/enrichment/consumers');
  const catchUp = await waitFor('catching up', (s) => group(s, 'enrichment').lag < 30);
  say(`${added.id} joined. The group caught up in ${catchUp} s`);

  say('4. Replay with a new consumer group');
  const before = await getState();
  const { groupId } = await call<{ groupId: string }>('POST', '/api/replay');
  const replayTime = await waitFor('replay', (s) => s.replay?.groupId === groupId && s.replay.caughtUpAfterMs !== null, 180_000);
  const after = await getState();
  say(`${groupId} read ${after.replay!.processed} articles. First offsets: ${JSON.stringify(after.replay!.firstOffsets)} (${replayTime} s)`);
  const starts = Object.fromEntries(group(after, 'replay').rows.map((row) => [row.partition, row.earliest]));
  check(JSON.stringify(after.replay!.firstOffsets) === JSON.stringify(starts), 'the replay started at the oldest event of every partition');
  for (const role of ['enrichment', 'trending', 'live-feed'] as Role[]) {
    const old = group(before, role).rows;
    const now = group(after, role).rows;
    check(now.every((row, i) => (row.committed ?? 0) >= (old[i]!.committed ?? 0)), `group ${role} was not moved back (lag ${group(after, role).lag})`);
  }
  say('Finished. All steps really happened in Kafka.');
}

run().catch((error) => {
  console.error(`[DEMO] ${error instanceof Error ? error.message : error}`);
  process.exit(1);
});

import assert from 'node:assert/strict';
import { test } from 'node:test';
import { PREVIEW_ALL_CONCURRENCY, runBounded } from './drain-preview.ts';
import {
  OCCUPANCY_CONCURRENCY,
  fillOccupancy,
  occupancyFills,
  occupancyPath,
  pageOccupancyTargets,
  settleOccupancy,
} from './node-occupancy.ts';

const NODE = '0b4f5c1e-7d2a-4c9b-9f31-2a6e8d0c5b17';

test('a count reads the single-node endpoint with occupancy', () => {
  assert.equal(occupancyPath(NODE), `/v1/nodes/${NODE}?include_occupancy=true`);
});

test('a counted node shows its counts', () => {
  const row = settleOccupancy(undefined, { ok: true, value: { sandboxes_active: 3, sandboxes_local_snapshots: 1 } }, 1000);
  assert.deepEqual(row, { counted: { sandboxes_active: 3, sandboxes_local_snapshots: 1, atMs: 1000 }, unavailable: false });
});

test('a zero count is a count, not a missing one', () => {
  const row = settleOccupancy(undefined, { ok: true, value: { sandboxes_active: 0, sandboxes_local_snapshots: 0 } }, 1000);
  assert.equal(row.unavailable, false);
  assert.equal(row.counted?.sandboxes_active, 0);
});

test('an API that reports the count unavailable leaves the row unavailable', () => {
  const row = settleOccupancy(
    undefined,
    { ok: true, value: { sandboxes_active: null, sandboxes_local_snapshots: null, occupancy_unavailable: true } },
    1000,
  );
  assert.deepEqual(row, { counted: null, unavailable: true });
});

// An older api never sends the marker; a count it cannot compute fails the
// read, and the row shows "occupancy unavailable". Null counts without the
// marker are treated the same way, defensively.
test('null counts without the marker are unavailable too', () => {
  const row = settleOccupancy(undefined, { ok: true, value: { sandboxes_active: null, sandboxes_local_snapshots: null } }, 1000);
  assert.deepEqual(row, { counted: null, unavailable: true });
});

test('a failed read leaves the row unavailable', () => {
  assert.deepEqual(settleOccupancy(undefined, { ok: false, error: new Error('500') }, 1000), { counted: null, unavailable: true });
});

test('an unavailable count keeps the last counted value, marked unavailable', () => {
  const previous = { counted: { sandboxes_active: 2, sandboxes_local_snapshots: 0, atMs: 500 }, unavailable: false };
  for (const result of [
    { ok: false as const, error: new Error('timeout') },
    { ok: true as const, value: { sandboxes_active: null, sandboxes_local_snapshots: null, occupancy_unavailable: true } },
  ]) {
    assert.deepEqual(settleOccupancy(previous, result, 1000), { counted: previous.counted, unavailable: true });
  }
  const recovered = settleOccupancy(
    { counted: previous.counted, unavailable: true },
    { ok: true, value: { sandboxes_active: 1, sandboxes_local_snapshots: 0 } },
    2000,
  );
  assert.deepEqual(recovered, { counted: { sandboxes_active: 1, sandboxes_local_snapshots: 0, atMs: 2000 }, unavailable: false });
});

const rows = (n: number, role: (i: number) => string = () => 'worker') => Array.from({ length: n }, (_, i) => ({ id: `n${i}`, role: role(i) }));

test('only the current page is counted', () => {
  const fleet = rows(2000);
  assert.deepEqual(pageOccupancyTargets(fleet, 1, 25), fleet.slice(0, 25).map((r) => r.id));
  assert.deepEqual(pageOccupancyTargets(fleet, 3, 10), fleet.slice(20, 30).map((r) => r.id));
  assert.deepEqual(pageOccupancyTargets(fleet, 80, 25), fleet.slice(1975, 2000).map((r) => r.id));
});

test('a page past the end is clamped to the last page, as the table shows it', () => {
  const fleet = rows(30);
  assert.deepEqual(pageOccupancyTargets(fleet, 9, 25), fleet.slice(25).map((r) => r.id));
  assert.deepEqual(pageOccupancyTargets([], 4, 25), []);
});

test('cluster nodes host no sandboxes and are not counted', () => {
  const fleet = rows(4, (i) => (i % 2 ? 'cluster' : 'worker'));
  assert.deepEqual(pageOccupancyTargets(fleet, 1, 25), ['n0', 'n2']);
});

// One gate per read: the read waits on `promise` until `open()`.
function gates(n: number) {
  const all = Array.from({ length: n }, () => {
    let open!: () => void;
    const promise = new Promise<void>((resolve) => { open = resolve; });
    return { promise, open };
  });
  return { all };
}

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

test('a fill keeps at most OCCUPANCY_CONCURRENCY reads in flight and fills each row as it settles', async () => {
  const ids = rows(20).map((r) => r.id);
  const { all } = gates(ids.length);
  let inFlight = 0;
  let most = 0;
  const started: string[] = [];
  const filled = new Map<string, ReturnType<typeof settleOccupancy>>();
  const read = async (id: string) => {
    const i = ids.indexOf(id);
    started.push(id);
    inFlight += 1;
    most = Math.max(most, inFlight);
    await all[i].promise;
    inFlight -= 1;
    if (i === 7) throw new Error('500');
    if (i === 8) return { sandboxes_active: null, sandboxes_local_snapshots: null, occupancy_unavailable: true };
    return { sandboxes_active: i, sandboxes_local_snapshots: 0 };
  };
  const fill = fillOccupancy(ids, read, (id, result) => filled.set(id, settleOccupancy(filled.get(id), result, 0)), runBounded);
  for (let t = 0; t < 20; t += 1) await turn();
  assert.equal(started.length, OCCUPANCY_CONCURRENCY, 'the bound starts this many');
  assert.equal(filled.size, 0, 'nothing is filled before its read settles');
  // One settled read fills its row and frees one slot.
  all[2].open();
  for (let t = 0; t < 20; t += 1) await turn();
  assert.deepEqual([...filled.keys()], ['n2']);
  assert.equal(filled.get('n2')?.counted?.sandboxes_active, 2);
  assert.equal(started.length, OCCUPANCY_CONCURRENCY + 1);
  for (const gate of all) gate.open();
  await fill;
  assert.ok(most <= OCCUPANCY_CONCURRENCY, `at most ${OCCUPANCY_CONCURRENCY} in flight, saw ${most}`);
  assert.equal(most, OCCUPANCY_CONCURRENCY);
  // Each read in flight can hold an API pool connection during a database
  // stall, so the bound is the drain preview's.
  assert.equal(OCCUPANCY_CONCURRENCY, PREVIEW_ALL_CONCURRENCY, 'the bound is meant to match the drain preview\'s');
  assert.equal(filled.size, ids.length, 'every row is filled');
  assert.deepEqual(filled.get('n7'), { counted: null, unavailable: true }, 'a failed read');
  assert.deepEqual(filled.get('n8'), { counted: null, unavailable: true }, 'an unavailable count');
  assert.equal(filled.get('n19')?.counted?.sandboxes_active, 19);
});

test('an aborted fill fills nothing more and starts no more reads', async () => {
  const ids = rows(12).map((r) => r.id);
  const { all } = gates(ids.length);
  const abort = new AbortController();
  const started: string[] = [];
  const filled: string[] = [];
  const fill = fillOccupancy(
    ids,
    async (id) => {
      started.push(id);
      await all[ids.indexOf(id)].promise;
      return { sandboxes_active: 1, sandboxes_local_snapshots: 0 };
    },
    (id) => filled.push(id),
    runBounded,
    abort.signal,
  );
  for (let t = 0; t < 20; t += 1) await turn();
  abort.abort();
  for (const gate of all) gate.open();
  await fill;
  assert.equal(started.length, OCCUPANCY_CONCURRENCY);
  assert.deepEqual(filled, []);
});

// The 30 s tick polls: a fill that outlasts it (each read can wait out the
// statement timeout) settles its last rows instead of restarting from row 1.
test('a poll while a fill is running neither aborts nor restarts it; an explicit fill does', async () => {
  const fills = occupancyFills();
  const runs: Array<{ signal: AbortSignal; end: () => void }> = [];
  const fill = (signal: AbortSignal) => {
    let end!: () => void;
    const done = new Promise<void>((resolve) => { end = resolve; });
    runs.push({ signal, end });
    return done;
  };
  assert.equal(fills.poll(fill), true, 'nothing running, so the tick fills');
  assert.equal(fills.poll(fill), false, 'the fill is still running');
  await turn();
  assert.equal(fills.poll(fill), false);
  assert.equal(runs.length, 1, 'the poll started no second fill');
  assert.equal(runs[0].signal.aborted, false, 'the poll did not abort the running fill');

  // A page change, Refresh, a node action, or a list refresh that changes which
  // rows are on the page restarts the fill.
  fills.restart(fill);
  assert.equal(runs.length, 2);
  assert.equal(runs[0].signal.aborted, true, 'the explicit fill aborts the running one');
  assert.equal(runs[1].signal.aborted, false);
  // The aborted fill ending does not mark the newer one finished.
  runs[0].end();
  await turn();
  assert.equal(fills.poll(fill), false, 'the newer fill is still running');
  assert.equal(runs.length, 2);

  runs[1].end();
  await turn();
  assert.equal(fills.poll(fill), true, 'once the fill ends, the next tick fills again');
  assert.equal(runs.length, 3);
  fills.close();
  assert.equal(runs[2].signal.aborted, true, 'unmount aborts the running fill');
});

// A Refresh or node action that finishes after unmount restarts the fill; the
// closed fills start nothing, so no reads outlive the page.
test('closed fills start nothing until opened again', () => {
  const fills = occupancyFills();
  const runs: AbortSignal[] = [];
  const fill = (signal: AbortSignal) => {
    runs.push(signal);
    return new Promise<void>(() => {});
  };
  fills.close();
  fills.restart(fill);
  assert.equal(fills.poll(fill), false, 'a closed tick skips');
  assert.equal(runs.length, 0, 'closed, neither restart nor poll starts a fill');

  // StrictMode's setup, cleanup, setup ends open.
  fills.open();
  fills.restart(fill);
  assert.equal(runs.length, 1, 'open again, restart fills');
  fills.close();
  assert.equal(runs[0].aborted, true);
  fills.open();
  assert.equal(fills.poll(fill), true, 'open again, the tick fills');
  assert.equal(runs.length, 2);
});

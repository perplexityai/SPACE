import assert from 'node:assert/strict';
import { test } from 'node:test';
import { liveness } from './node-drain.ts';
import { compareNodes, isNodeSortKey, NODE_SORT_KEYS, sortNodes } from './node-sort.ts';
import type { NodeSortKey } from './node-sort.ts';

const NOW = Date.parse('2026-01-01T12:00:00Z');
const iso = (atMs: number) => new Date(atMs).toISOString();

// Synthetic rows in the API's order; `id` only names them in assertions.
interface TestNode {
  id: string;
  name: string | null;
  role: string;
  managed_by: string;
  state: string | null;
  drain_phase: string | null;
  drain_engine?: string;
  instance_id?: string | null;
  last_heartbeat: string | null;
  status: { observed_at: string; stale_after: string; stale: boolean; reachable: boolean } | null;
}

const node = (id: string, fields: Partial<TestNode> = {}): TestNode => ({
  id,
  name: id,
  role: 'worker',
  managed_by: 'k8s',
  state: 'ready',
  drain_phase: null,
  instance_id: null,
  last_heartbeat: null,
  status: null,
  ...fields,
});
// As the nodes page derives them: a cluster node has no liveness.
const facts = (n: TestNode) => ({ liveness: n.role === 'cluster' ? null : liveness(n as Parameters<typeof liveness>[0], NOW) });
const ids = (rows: readonly { id?: string }[]) => rows.map((row) => (row as TestNode).id);
const both = (rows: readonly TestNode[], key: NodeSortKey) => [
  ids(sortNodes(rows, key, 'ascend', facts as never)),
  ids(sortNodes(rows, key, 'descend', facts as never)),
];

test('names sort by number within the name, ignoring case, nameless last either way', () => {
  const rows = [
    node('worker-10'),
    node('nameless', { name: null }),
    node('Worker-9'),
    node('worker-2'),
    node('worker-10-again', { name: 'worker-10' }),
  ];
  assert.deepEqual(both(rows, 'name'), [
    ['worker-2', 'Worker-9', 'worker-10', 'worker-10-again', 'nameless'],
    ['worker-10', 'worker-10-again', 'Worker-9', 'worker-2', 'nameless'],
  ]);
});

test('role, substrate and state sort as text, a missing state as the "registered" the list shows', () => {
  const rows = [
    node('a', { role: 'worker', managed_by: 'space', state: 'ready' }),
    node('b', { role: 'builder', managed_by: 'k8s', state: null }),
    node('c', { role: 'cluster', managed_by: 'k8s', state: 'deleted' }),
  ];
  assert.deepEqual(both(rows, 'role'), [['b', 'c', 'a'], ['a', 'c', 'b']]);
  // Ties keep the given order in both directions.
  assert.deepEqual(both(rows, 'substrate'), [['b', 'c', 'a'], ['a', 'b', 'c']]);
  assert.deepEqual(both(rows, 'state'), [['c', 'a', 'b'], ['b', 'a', 'c']]);
});

// What the admin API sends: a status observed `agoMs` before NOW, stale
// `staleInMs` from it, and `last_heartbeat` as the row's (here a registration
// stamp a day old, as on Direct). `stale` is the API's flag, by its own clock.
const observed = (agoMs: number, staleInMs: number, reachable = true, stale = staleInMs <= 0) => ({
  last_heartbeat: iso(NOW - 24 * 60 * 60_000),
  status: { observed_at: iso(NOW - agoMs), stale_after: iso(NOW + staleInMs), stale, reachable },
});

test('liveness sorts never reported, then stale and unreachable longest-silent first, then live in API order; cluster last', () => {
  const rows = [
    node('live-a', observed(5_000, 60_000)),
    node('never-1'),
    node('stale-10m', observed(600_000, -1)),
    node('cluster', { role: 'cluster' }),
    node('unreachable-30m', observed(1_800_000, 60_000, false)),
    node('live-b', observed(50_000, 60_000)),
    node('heartbeat-only-20m', { last_heartbeat: iso(NOW - 1_200_000) }),
    node('never-2'),
    node('live-c', observed(1_000, 60_000)),
  ];
  assert.deepEqual(both(rows, 'liveness'), [
    ['never-1', 'never-2', 'unreachable-30m', 'heartbeat-only-20m', 'stale-10m', 'live-a', 'live-b', 'live-c', 'cluster'],
    ['live-a', 'live-b', 'live-c', 'stale-10m', 'heartbeat-only-20m', 'unreachable-30m', 'never-1', 'never-2', 'cluster'],
  ]);
});

test('liveness sorts by the API timestamps, so a browser clock behind the cluster does not tie them', () => {
  // The cluster's clock is minutes ahead: each observation is in the
  // browser's future, and every displayed silence clamps to zero. The API
  // has marked `api-stale` stale by its clock though its stale_after is
  // still ahead by the browser's, so it sorts with the stale, not the live.
  const rows = [
    node('live', observed(-4 * 60_000, 60 * 60_000)),
    node('unreachable-late', observed(-8 * 60_000, 60 * 60_000, false)),
    node('heartbeat-only', { last_heartbeat: iso(NOW + 6 * 60_000) }),
    node('api-stale', observed(-3 * 60_000, 5 * 60_000, true, true)),
    node('unreachable-early', observed(-5 * 60_000, 60 * 60_000, false)),
  ];
  assert.deepEqual(rows.map((row) => facts(row).liveness?.state), ['live', 'unreachable', 'stale', 'stale', 'unreachable']);
  assert.deepEqual(rows.slice(1).map((row) => {
    const l = facts(row).liveness;
    return l && 'atLeastMs' in l ? l.atLeastMs : l && 'silentMs' in l ? l.silentMs : null;
  }), [0, 0, 0, 0]);
  assert.deepEqual(both(rows, 'liveness'), [
    ['api-stale', 'unreachable-early', 'heartbeat-only', 'unreachable-late', 'live'],
    ['live', 'unreachable-late', 'heartbeat-only', 'unreachable-early', 'api-stale'],
  ]);
});

test('drains sort in phase order, then a v2 drain cancelling, then an unknown phase, undrained nodes last', () => {
  const rows = [
    node('none'),
    node('terminating', { drain_phase: 'terminating' }),
    node('other', { drain_phase: 'paused' }),
    node('cancelling', { drain_engine: 'v2' }),
    node('drained', { drain_phase: 'drained' }),
    node('none-v1', { drain_engine: 'v1' }),
    node('draining', { drain_phase: 'draining', drain_engine: 'v2' }),
  ];
  assert.deepEqual(both(rows, 'drain'), [
    ['draining', 'drained', 'terminating', 'cancelling', 'other', 'none', 'none-v1'],
    ['other', 'cancelling', 'terminating', 'drained', 'draining', 'none', 'none-v1'],
  ]);
});

test('instance ids sort as text; none recorded, and an older API that sends none, go last', () => {
  const rows = [
    node('b', { instance_id: 'i-0bbbbbbbbbbbbbbb0' }),
    node('null'),
    node('older', { instance_id: undefined }),
    node('a', { instance_id: 'i-0aaaaaaaaaaaaaaa0' }),
  ];
  delete rows[2].instance_id;
  assert.deepEqual(both(rows, 'instance_id'), [['a', 'b', 'null', 'older'], ['b', 'a', 'null', 'older']]);
  assert.equal(compareNodes('instance_id', 'descend', rows[1], rows[2], facts), 0);
});

test('without a sort the API order stands, and sorting never reorders the rows it was given', () => {
  const rows = [node('b'), node('a')];
  assert.deepEqual(ids(sortNodes(rows, null, null, facts)), ['b', 'a']);
  assert.deepEqual(ids(sortNodes(rows, 'name', null, facts)), ['b', 'a']);
  assert.deepEqual(ids(sortNodes(rows, 'name', 'ascend', facts)), ['a', 'b']);
  assert.deepEqual(ids(rows), ['b', 'a']);
});

test('only the columns the list sorts are sort keys', () => {
  for (const key of NODE_SORT_KEYS) assert.ok(isNodeSortKey(key), key);
  for (const key of ['endpoint', 'address', 'actions', undefined, null, 3]) assert.equal(isNodeSortKey(key), false, String(key));
});

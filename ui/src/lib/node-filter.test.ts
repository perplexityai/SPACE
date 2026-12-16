import assert from 'node:assert/strict';
import { test } from 'node:test';
import { liveness } from './node-drain.ts';
import { listedNodes, listedWorkers, matchesNodeText, shownName } from './node-filter.ts';
import type { HeartbeatFilter } from './node-filter.ts';

const NOW = Date.parse('2026-01-01T12:00:00Z');
const iso = (atMs: number) => new Date(atMs).toISOString();

// Synthetic rows; `id` only names them in assertions.
interface TestNode {
  id: string;
  name: string | null;
  address: string | null;
  instance_id?: string | null;
  role: string;
  k8s_node_name: string | null;
  k8s_node_present?: boolean;
  cordoned?: boolean;
  drain_phase: string | null;
  drain_engine?: string;
  last_heartbeat: string | null;
  status: { observed_at: string; stale_after: string; stale: boolean; reachable: boolean } | null;
}

// What the admin API sends for a node observed `agoMs` before NOW.
const observed = (agoMs: number, stale: boolean, reachable = true) => ({
  last_heartbeat: iso(NOW - agoMs),
  status: { observed_at: iso(NOW - agoMs), stale_after: iso(stale ? NOW - 1 : NOW + 60_000), stale, reachable },
});
const STALE = observed(600_000, true);
const UNREACHABLE = observed(5_000, false, false);
const NEVER = { last_heartbeat: null, status: null };

// A live worker unless `fields` say otherwise.
const node = (id: string, fields: Partial<TestNode> = {}): TestNode => ({
  id,
  name: `${id}.example.internal`,
  address: null,
  instance_id: null,
  role: 'worker',
  k8s_node_name: id,
  drain_phase: null,
  ...observed(1_000, false),
  ...fields,
});
const livenessOf = (n: TestNode) => liveness(n as Parameters<typeof liveness>[0], NOW);
const list = (rows: readonly TestNode[], heartbeat: HeartbeatFilter, text: string) =>
  listedNodes(rows, { heartbeat, text }, livenessOf).listed;
const ids = (rows: readonly { id: string }[]) => rows.map((row) => row.id);

test('the text matches part of the name, address or instance ID, ignoring case and the spaces around it', () => {
  const row = {
    id: '7c1e5a90-1111-4222-8333-444455556666',
    name: 'ip-10-0-12-34.example.internal',
    address: '10.0.12.34',
    instance_id: 'i-0abc12345678def90',
  };
  for (const text of ['10-0-12', 'EXAMPLE.Internal', '0.12.3', '10.0.12.34', 'i-0abc', '5678DEF', '  i-0abc12345678def90  ']) {
    assert.equal(matchesNodeText(row, text), true, text);
  }
  // The last is the start of the node's ID, which the list does not show for a named node.
  for (const text of ['10.0.12.35', 'i-0abd', '10 0 12', '7c1e5a90']) {
    assert.equal(matchesNodeText(row, text), false, text);
  }
});

test('empty text matches every node, and a field the node does not have matches nothing', () => {
  // No name or address, and no instance ID at all, as an API that predates it sends.
  const blank = { id: '3f9a1c2e-1111-4222-8333-444455556666', name: null, address: null };
  assert.equal(matchesNodeText(blank, ''), true);
  assert.equal(matchesNodeText(blank, '   '), true);
  assert.equal(matchesNodeText(blank, 'null'), false);
  assert.equal(matchesNodeText(blank, 'undefined'), false);
  assert.equal(matchesNodeText({ ...blank, instance_id: null }, 'null'), false);
  assert.equal(matchesNodeText({ ...blank, instance_id: 'i-0abc12345678def90' }, 'I-0ABC'), true);
});

test('a node with no name matches by the start of its ID, which the list shows as its name', () => {
  const nameless = { id: '3f9a1c2e-1111-4222-8333-444455556666', name: null, address: null };
  assert.equal(shownName(nameless), '3f9a1c2e');
  assert.equal(shownName({ ...nameless, name: 'worker-a' }), 'worker-a');
  for (const text of ['3f9a1c2e', '9A1C', ' 3f9a ']) {
    assert.equal(matchesNodeText(nameless, text), true, text);
  }
  // Only the part the list shows: not the rest of the ID.
  for (const text of ['3f9a1c2e-1', '4222', '444455556666']) {
    assert.equal(matchesNodeText(nameless, text), false, text);
  }
});

test('the heartbeat and text filters narrow the loaded rows together, in the order loaded', () => {
  const rows = [
    node('a-live', { address: '10.0.1.1' }),
    node('b-stale', { address: '10.0.1.2', ...STALE }),
    node('c-unreachable', { address: '10.0.2.3', ...UNREACHABLE }),
    node('d-never', { address: '10.0.1.4', ...NEVER }),
    node('e-live', { address: '10.0.2.5' }),
    // A cluster node has no heartbeat: text alone lists it, a heartbeat choice never does.
    node('f-cluster', { address: '10.0.1.6', role: 'cluster', ...NEVER }),
  ];
  assert.deepEqual(ids(list(rows, 'all', '')), ids(rows));
  assert.deepEqual(ids(list(rows, 'all', '10.0.1.')), ['a-live', 'b-stale', 'd-never', 'f-cluster']);
  assert.deepEqual(ids(list(rows, 'stale', '')), ['b-stale', 'c-unreachable', 'd-never']);
  assert.deepEqual(ids(list(rows, 'stale', '10.0.1.')), ['b-stale', 'd-never']);
  assert.deepEqual(ids(list(rows, 'fresh', '')), ['a-live', 'e-live']);
  assert.deepEqual(ids(list(rows, 'fresh', '10.0.1.')), ['a-live']);
  assert.deepEqual(ids(list(rows, 'fresh', '10.0.9.')), []);
});

test('the check targets are every worker the filters leave, whichever roles the role filter loaded', () => {
  const workers = Array.from({ length: 30 }, (_, i) => node(`worker-${i}`, {
    address: `10.0.${i < 20 ? 1 : 2}.${i}`,
    ...(i === 3 ? STALE : {}),
  }));
  const builder = node('builder-0', { role: 'builder', address: '10.0.1.200' });
  const cluster = node('cluster-0', { role: 'cluster', address: '10.0.1.201', ...NEVER });
  // As "All roles" loads them.
  const all = [...workers, builder, cluster];
  assert.deepEqual(ids(listedWorkers(list(all, 'all', ''))), ids(workers));
  const inSubnet = list(all, 'all', '10.0.1.');
  assert.deepEqual(ids(inSubnet), [...ids(workers.slice(0, 20)), 'builder-0', 'cluster-0']);
  assert.deepEqual(ids(listedWorkers(inSubnet)), ids(workers.slice(0, 20)));
  assert.deepEqual(ids(listedWorkers(list(all, 'stale', '10.0.1.'))), ['worker-3']);
  assert.deepEqual(ids(listedWorkers(list(all, 'fresh', 'worker-3.'))), []);
  // As the "Builder" role loads them: the text narrows those rows, and none is a worker to check.
  assert.deepEqual(ids(list([builder], 'all', '10.0.1.')), ['builder-0']);
  assert.deepEqual(listedWorkers(list([builder], 'all', '10.0.1.')), []);
  // As the "Worker" role loads them.
  assert.deepEqual(ids(listedWorkers(list(workers, 'all', '10.0.2.'))), ids(workers.slice(20)));
});

test('a recorded drain keeps a gone node tagged, counted and listed', () => {
  const rows = [
    node('present', { ...STALE, k8s_node_present: true }),
    node('cordoned', { ...NEVER, k8s_node_present: true, cordoned: true }),
    node('reporting', { k8s_node_present: false }),
    node('silent', { ...STALE, k8s_node_present: false }),
    node('unreachable', { ...UNREACHABLE, k8s_node_present: false }),
    node('draining', { ...STALE, k8s_node_present: false, drain_phase: 'draining' }),
    node('cancelling', { ...NEVER, k8s_node_present: false, drain_engine: 'v2' }),
    node('active-drain', { drain_phase: 'draining' }),
    node('live-cancel', { drain_engine: 'v2' }),
    node('cluster', { ...NEVER, role: 'cluster', k8s_node_present: true }),
    node('missing-cluster', { ...NEVER, role: 'cluster', k8s_node_present: false }),
    node('drained-cluster', { ...NEVER, role: 'cluster', k8s_node_present: false, drain_phase: 'drained' }),
    node('reporting-cluster', { role: 'cluster', k8s_node_present: false }),
  ];
  const view = (focus: 'all' | 'draining' | 'cordoned') =>
    listedNodes(rows, { heartbeat: 'all', text: '', focus }, livenessOf);
  const { listed, fleet, gone, hidden } = view('all');
  assert.deepEqual(ids(listed), ['present', 'cordoned', 'reporting', 'draining', 'cancelling', 'active-drain', 'live-cancel', 'cluster', 'drained-cluster', 'reporting-cluster']);
  assert.deepEqual([...gone], ['silent', 'unreachable', 'draining', 'cancelling', 'missing-cluster', 'drained-cluster']);
  assert.equal(hidden, 3);
  assert.deepEqual(fleet, { current: 10, notLive: 4, draining: 5, cordoned: 1 });
  assert.deepEqual(ids(view('draining').listed), ['draining', 'cancelling', 'active-drain', 'live-cancel', 'drained-cluster']);
  assert.deepEqual(ids(list(rows, 'stale', '')), ['present', 'cordoned', 'draining', 'cancelling']);
  assert.deepEqual(ids(list(rows, 'fresh', '')), ['reporting', 'active-drain', 'live-cancel']);
  assert.deepEqual(ids(listedWorkers(list(rows, 'stale', ''))), ['present', 'cordoned', 'draining', 'cancelling']);
  assert.deepEqual(ids(view('cordoned').listed), ['cordoned']);
});

test('an older API or cold cache omitting k8s_node_present hides nothing', () => {
  const rows = [
    node('stale', STALE),
    node('never', NEVER),
    node('legacy', { ...NEVER, cordoned: false }),
    node('unnamed', { ...NEVER, k8s_node_name: null }),
    node('no-name', { ...NEVER, k8s_node_name: null, k8s_node_present: false }),
  ];
  assert.deepEqual(ids(list(rows, 'all', '')), ids(rows));
});

test('the hidden count is the extra matches; preview includes those workers only when shown', () => {
  const absent = { ...NEVER, k8s_node_present: false };
  const rows = [node('other', absent), node('west-worker', absent), node('west-builder', { ...absent, role: 'builder' }), node('west-live')];
  const filter = (text: string, heartbeat: HeartbeatFilter, showGone = false) =>
    listedNodes(rows, { heartbeat, text, showGone }, livenessOf);
  const hidden = filter('west', 'all');
  assert.equal(hidden.hidden, 2);
  assert.deepEqual(ids(listedWorkers(hidden.listed)), ['west-live']);
  assert.equal(filter('west', 'fresh').hidden, 0);
  assert.equal(filter('west-worker', 'all').hidden, 1);
  assert.deepEqual(filter('west-worker', 'all').listed, []);
  const visible = filter('west', 'all', true);
  assert.equal(visible.hidden, 0);
  assert.deepEqual(ids(listedWorkers(visible.listed)), ['west-worker', 'west-live']);
  assert.deepEqual(ids(filter('west', 'stale', true).listed), ['west-worker', 'west-builder']);
});

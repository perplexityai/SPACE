import type { Liveness } from './node-drain';
import type { AdminNodeResponse } from './types';

// The nodes list's column sorts. Every sort is stable, so nodes that tie keep
// the API's order (role, then name), which is also the order with no sort
// chosen. A node with no value for the column (no name, no drain, no
// liveness, no instance id) goes last in either direction, so flipping a
// sort never brings the blanks to the top.

export type NodeSortKey = 'name' | 'role' | 'substrate' | 'state' | 'liveness' | 'drain' | 'instance_id';
export type NodeSortOrder = 'ascend' | 'descend';

export const NODE_SORT_KEYS: readonly NodeSortKey[] = ['name', 'role', 'substrate', 'state', 'liveness', 'drain', 'instance_id'];

export type SortableNode = Pick<AdminNodeResponse, 'name' | 'role' | 'managed_by' | 'state' | 'drain_phase' | 'drain_engine'> & {
  instance_id?: string | null;
};

// What the list knows about a node beyond its own fields: its liveness (null
// for a role without a heartbeat).
export interface NodeSortFacts {
  liveness: Liveness | null;
}

// A drain's phases in the order a drain moves through them, then a v2 drain
// cancelling on the node (no phase, as the Drain cell shows it), then a phase
// this console does not know.
const DRAIN_PHASE_ORDER = ['draining', 'drained', 'terminating'];
const DRAIN_CANCELLING_RANK = DRAIN_PHASE_ORDER.length;
const DRAIN_UNKNOWN_RANK = DRAIN_PHASE_ORDER.length + 1;

type SortValue = string | number | [number, string | number];

// Ascending: never reported first, as the oldest; then stale and unreachable
// together by the timestamp they are silent since, oldest first; then live,
// all tied so they keep the API's order. Descending reverses all of it.
function livenessValue(live: Liveness): [number, number] {
  switch (live.state) {
    case 'never':
      return [0, 0];
    case 'stale':
      return [1, live.heardAtMs];
    case 'unreachable':
      return [1, live.sinceMs];
    case 'live':
      return [2, 0];
  }
}

function sortValue(key: NodeSortKey, node: SortableNode, facts: NodeSortFacts): SortValue | null {
  switch (key) {
    case 'name':
      return node.name || null;
    case 'role':
      return node.role;
    case 'substrate':
      return node.managed_by;
    case 'state':
      // As the list shows it.
      return node.state || 'registered';
    case 'liveness':
      return facts.liveness && livenessValue(facts.liveness);
    case 'drain': {
      if (!node.drain_phase) return node.drain_engine === 'v2' ? [DRAIN_CANCELLING_RANK, ''] : null;
      const rank = DRAIN_PHASE_ORDER.indexOf(node.drain_phase);
      return [rank === -1 ? DRAIN_UNKNOWN_RANK : rank, node.drain_phase];
    }
    case 'instance_id':
      return node.instance_id || null;
  }
}

const text = new Intl.Collator('en', { numeric: true, sensitivity: 'base' });

function compareValues(a: SortValue, b: SortValue): number {
  if (typeof a === 'number' && typeof b === 'number') return a - b;
  if (typeof a === 'string' && typeof b === 'string') return text.compare(a, b);
  if (Array.isArray(a) && Array.isArray(b)) return a[0] - b[0] || compareValues(a[1], b[1]);
  return 0;
}

// Negative when `a` sorts before `b`; blanks last whatever the order.
export function compareNodes<T extends SortableNode>(
  key: NodeSortKey,
  order: NodeSortOrder,
  a: T,
  b: T,
  factsOf: (node: T) => NodeSortFacts,
): number {
  const left = sortValue(key, a, factsOf(a));
  const right = sortValue(key, b, factsOf(b));
  if (left === null || right === null) return left === right ? 0 : left === null ? 1 : -1;
  const cmp = compareValues(left, right);
  return order === 'descend' ? -cmp : cmp;
}

// A sorted copy; `nodes` itself is left in its order. No key returns the
// nodes in the order given. `Array.prototype.sort` is stable, which keeps
// ties in that order.
export function sortNodes<T extends SortableNode>(
  nodes: readonly T[],
  key: NodeSortKey | null,
  order: NodeSortOrder | null,
  factsOf: (node: T) => NodeSortFacts,
): T[] {
  const sorted = [...nodes];
  if (!key || !order) return sorted;
  return sorted.sort((a, b) => compareNodes(key, order, a, b, factsOf));
}

export function isNodeSortKey(value: unknown): value is NodeSortKey {
  return typeof value === 'string' && (NODE_SORT_KEYS as readonly string[]).includes(value);
}

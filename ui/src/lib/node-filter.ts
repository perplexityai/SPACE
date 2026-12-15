import type { Liveness } from './node-drain';
import type { AdminNodeResponse } from './types';

// The nodes list's filters over the rows the page loaded. The role filter is
// the API's: it decides which rows are loaded. The heartbeat and text filters
// narrow those rows here. What they leave is the listed set: the table's rows
// on all of its pages, the "N of M nodes" count, and the workers that "Check
// all listed workers" previews.

export type HeartbeatFilter = 'all' | 'stale' | 'fresh';

export interface NodeListFilters {
  heartbeat: HeartbeatFilter;
  text: string;
}

export type TextFilterableNode = Pick<AdminNodeResponse, 'id' | 'name' | 'address'> & {
  instance_id?: string | null;
};

// The name the list shows for a node: its own, or the start of its ID when
// it has none.
export function shownName(node: Pick<AdminNodeResponse, 'id' | 'name'>): string {
  return node.name || node.id.slice(0, 8);
}

// Whether the node's name as the list shows it, its address or its instance
// ID contains `text`, ignoring case and the spaces around `text`. Empty text
// matches every node; an address or instance ID the node does not have
// matches nothing.
export function matchesNodeText(node: TextFilterableNode, text: string): boolean {
  const wanted = text.trim().toLowerCase();
  if (!wanted) return true;
  return [shownName(node), node.address, node.instance_id].some((field) => !!field && field.toLowerCase().includes(wanted));
}

// The loaded rows that pass both filters, in the order given. `livenessOf`
// is the node's liveness as the list shows it, null for a role without a
// heartbeat, which neither heartbeat choice lists. Stale is not live as the
// Liveness column reads it: stale, unreachable or never reported.
export function listedNodes<T extends TextFilterableNode>(
  nodes: readonly T[],
  filters: NodeListFilters,
  livenessOf: (node: T) => Liveness | null,
): T[] {
  return nodes.filter((node) => {
    if (!matchesNodeText(node, filters.text)) return false;
    if (filters.heartbeat === 'all') return true;
    const live = livenessOf(node);
    return live !== null && (live.state !== 'live') === (filters.heartbeat === 'stale');
  });
}

// The nodes "Check all listed workers" previews: every worker in the listed
// set, whichever page of the table it is on.
export function listedWorkers<T extends { role: string }>(listed: readonly T[]): T[] {
  return listed.filter((node) => node.role === 'worker');
}

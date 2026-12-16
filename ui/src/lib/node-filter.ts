import { nodeGone, type Liveness } from './node-drain.ts';
import type { AdminNodeResponse } from './types';

// The nodes list's filters over the rows the page loaded. The role filter is
// the API's: it decides which rows are loaded. The other filters
// narrow those rows here. What they leave is the listed set: the table's rows
// on all of its pages, the "N of M nodes" count, and the workers that "Check
// all listed workers" previews.

export type HeartbeatFilter = 'all' | 'stale' | 'fresh';

export interface NodeListFilters {
  heartbeat: HeartbeatFilter;
  text: string;
  showGone?: boolean;
  focus?: 'all' | 'draining' | 'cordoned';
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

type InventoryNode = TextFilterableNode & Pick<AdminNodeResponse,
  'role' | 'k8s_node_name' | 'k8s_node_present' | 'cordoned' | 'drain_phase' | 'drain_engine'>;

// The fleet counts describe the current nodes in the loaded role. Only
// matching rows hidden by default count as hidden. A recorded drain can
// still be waiting on sandboxes after Kubernetes loses the Node.
export function listedNodes<T extends InventoryNode>(
  nodes: readonly T[],
  filters: NodeListFilters,
  livenessOf: (node: T) => Liveness,
) {
  const gone = new Set<string>();
  const fleet = { current: 0, notLive: 0, draining: 0, cordoned: 0 };
  let hidden = 0;
  const listed = nodes.filter((node) => {
    const live = livenessOf(node);
    const draining = !!node.drain_phase || !!node.drain_engine;
    const isGone = nodeGone(node, live);
    const hideByDefault = isGone && !draining;
    const expectsHeartbeat = node.role !== 'cluster';
    const notLive = live.state !== 'live';
    if (isGone) gone.add(node.id);
    if (!hideByDefault) {
      fleet.current++;
      if (expectsHeartbeat && notLive) fleet.notLive++;
      if (draining) fleet.draining++;
      if (node.cordoned) fleet.cordoned++;
    }
    if (filters.focus === 'draining' && !draining) return false;
    if (filters.focus === 'cordoned' && !node.cordoned) return false;
    if (filters.heartbeat !== 'all' && (!expectsHeartbeat || notLive !== (filters.heartbeat === 'stale'))) return false;
    if (!matchesNodeText(node, filters.text)) return false;
    if (hideByDefault && !filters.showGone) {
      hidden++;
      return false;
    }
    return true;
  });
  return { listed, hidden, gone, fleet };
}

// The nodes "Check all listed workers" previews: every worker in the listed
// set, whichever page of the table it is on.
export function listedWorkers<T extends { role: string }>(listed: readonly T[]): T[] {
  return listed.filter((node) => node.role === 'worker');
}

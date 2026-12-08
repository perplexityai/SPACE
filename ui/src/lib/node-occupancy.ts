import type { Settled, runBounded } from './drain-preview';
import type { AdminNodeResponse } from './types';

// The nodes list reads node metadata only and fills in each row's sandbox
// counts from the single-node read, whose counting statement is bounded by
// one node's rows; that read also runs the node's read-state queries.
// Counting a whole large fleet in one statement can outrun the database's
// statement timeout, so the list never asks for it.
//
// Only the rows on the table's current page are counted, at most
// OCCUPANCY_CONCURRENCY at once per fill in one tab, so a fleet of thousands
// costs a page of reads, not thousands. An aborted read may still finish on
// the server. During a database stall each read in flight can hold an API
// pool connection for up to the statement timeout, so the bound matches the
// drain preview's PREVIEW_ALL_CONCURRENCY; a test keeps the two equal.
export const OCCUPANCY_CONCURRENCY = 4;

// Like the node page's reads: a count that gets no answer fails like any other.
export const OCCUPANCY_READ_TIMEOUT_MS = 30_000;

export function occupancyPath(nodeId: string): string {
  return `/v1/nodes/${nodeId}?include_occupancy=true`;
}

// The part of the single-node response this reads.
export type OccupancyResponse = Pick<
  AdminNodeResponse,
  'sandboxes_active' | 'sandboxes_local_snapshots' | 'occupancy_unavailable'
>;

export interface CountedOccupancy {
  sandboxes_active: number;
  sandboxes_local_snapshots: number | null;
  atMs: number;
}

// One row's counts as the table shows them. `counted` is the last count that
// succeeded; `unavailable` says the latest count failed or the API reported it
// unavailable, so a `counted` value beside it is stale.
export interface RowOccupancy {
  counted: CountedOccupancy | null;
  unavailable: boolean;
}

// What one row's count read settled to, merged over what the row showed.
export function settleOccupancy(
  previous: RowOccupancy | undefined,
  result: Settled<OccupancyResponse>,
  atMs: number,
): RowOccupancy {
  const counted = previous?.counted ?? null;
  if (!result.ok) return { counted, unavailable: true };
  const response = result.value;
  if (response.occupancy_unavailable || response.sandboxes_active === null || response.sandboxes_active === undefined) {
    return { counted, unavailable: true };
  }
  return {
    counted: {
      sandboxes_active: response.sandboxes_active,
      sandboxes_local_snapshots: response.sandboxes_local_snapshots ?? null,
      atMs,
    },
    unavailable: false,
  };
}

// The rows on `current` of `rows` split into pages of `pageSize`, clamped to
// the last page as the table clamps it, in the order the table shows them.
// `rows` must be the rows in the order the table renders them, so the page
// sliced here is the page on screen. Cluster nodes host no sandboxes and are
// not counted.
export function pageOccupancyTargets<T extends { id: string; role: string }>(
  rows: T[],
  current: number,
  pageSize: number,
): string[] {
  const size = Math.max(1, pageSize);
  const lastPage = Math.max(1, Math.ceil(rows.length / size));
  const page = Math.min(Math.max(1, current), lastPage);
  return rows
    .slice((page - 1) * size, page * size)
    .filter((row) => row.role !== 'cluster')
    .map((row) => row.id);
}

// Counts each of `nodeIds` with `read`, at most OCCUPANCY_CONCURRENCY at once
// through `bounded` (the page's `runBounded`), and hands each row's result to
// `onRow` as it settles. Nothing is handed on once `signal` aborts: a newer
// fill owns the rows then.
export async function fillOccupancy(
  nodeIds: string[],
  read: (nodeId: string) => Promise<OccupancyResponse>,
  onRow: (nodeId: string, result: Settled<OccupancyResponse>) => void,
  bounded: typeof runBounded,
  signal?: AbortSignal,
): Promise<void> {
  await bounded(
    nodeIds,
    OCCUPANCY_CONCURRENCY,
    read,
    (index, result) => {
      if (signal?.aborted) return;
      onRow(nodeIds[index], result);
    },
    signal,
  );
}

// Runs the page's fills one at a time. `restart` aborts the fill in flight and
// starts a new one: the explicit triggers (a page change, Refresh, a node
// action, or a list refresh that changes which rows are on the page) want the
// rows counted now. `poll` is the periodic tick: like `serialReads().poll`, it
// starts nothing while a fill is running, however long that fill takes, so a
// slow fill settles its last rows instead of restarting from its first.
// `close` aborts the fill on unmount, and until `open` neither starts one: a
// Refresh or node action that finishes after unmount starts no reads that
// nothing would abort. It starts open.
export interface OccupancyFills {
  // Starts `fill` unless one is running or the fills are closed; false when
  // the tick skips.
  poll(fill: (signal: AbortSignal) => Promise<void>): boolean;
  restart(fill: (signal: AbortSignal) => Promise<void>): void;
  open(): void;
  close(): void;
}

export function occupancyFills(): OccupancyFills {
  // The running fill's controller, cleared when that fill ends. An aborted
  // fill that ends after a newer one started leaves it set.
  let running: AbortController | null = null;
  let closed = false;
  const restart = (fill: (signal: AbortSignal) => Promise<void>) => {
    if (closed) return;
    running?.abort();
    const abort = new AbortController();
    running = abort;
    void fill(abort.signal)
      .catch(() => {})
      .finally(() => {
        if (running === abort) running = null;
      });
  };
  return {
    poll: (fill) => {
      if (closed || running) return false;
      restart(fill);
      return true;
    },
    restart,
    open: () => {
      closed = false;
    },
    close: () => {
      closed = true;
      running?.abort();
      running = null;
    },
  };
}

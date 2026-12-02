// What the node page and the nodes list show of a v2 drain preview:
// `GET /v1/nodes/{id}/drain-v2-preview` (`routes/admin/nodes/drain_preview.rs`).
// The node answers what an evacuating v2 drain would find on it now, and
// changes nothing: it seals nothing, starts nothing and writes nothing. A node
// a v2 drain holds isn't previewed. Evidence the API rejects, from the node's
// receipt or the control-plane snapshot, is a 200 whose verdict is
// `unknown`; a node that gave no usable evidence is a 503, and the API's
// other refusals keep their own statuses (`previewFailure`). The API never
// answers 502 or 504, which an edge proxy in front of the console can
// replace with its own page.

export const PREVIEW_CHANGES_NOTHING =
  "A readiness check is read-only: it does not cordon the node or start a drain.";

// The preview buttons' tooltip: what a preview changes, and what it leaves
// to a drain.
export const PREVIEW_TOOLTIP = `${PREVIEW_CHANGES_NOTHING} Conditions can change after the check. CLEAN describes this worker only and does not check the cluster evacuation cap. :drain can still return 409 (drain_v2_evacuation_cap). CLEAN is not permission to terminate.`;

// How long the console waits for one preview. The API bounds a preview once
// it has authorized the caller, from its reads of the node's rows through
// its connect to the node's answer, at 60 s (`DRAIN_PREVIEW_DEADLINE` in
// `routes/admin/nodes/drain_preview.rs`). This waits longer, so it covers the
// whole request and the API's own answer, a timeout among them, arrives
// first.
export const DRAIN_PREVIEW_TIMEOUT_MS = 75_000;

// The bound on previews in flight at once from the nodes list.
export const PREVIEW_ALL_CONCURRENCY = 4;

export interface DrainPreviewBlocked {
  // A node-wide problem, such as a scan that failed.
  reason: string;
}

// What a pending sandbox waits on, as the node's `DrainWait` says: `hold`, kept
// running until the drain evacuates; `moving`, the drain making it durable
// (a suspend, a publication, an upload, or a wait for a window slot or disk
// room for one); `external`, work the drain doesn't drive (an activation or a
// user's snapshot in flight, a warm-pool eviction, a transition that isn't
// moving); `unspecified`, a wait the API doesn't know. Any other value is one
// this console doesn't know.
export type DrainWait = 'hold' | 'moving' | 'external' | 'unspecified' | string;

export interface DrainPreviewPending {
  sandbox_id: string;
  wait: DrainWait;
  // A started VM at the node's planning read.
  running: boolean;
  // Human text for display: what keeps the sandbox from moving yet.
  reason?: string;
  // When the row entered the state it waits in, in Unix seconds by the
  // node's clock.
  since?: number;
}

export interface DrainPreviewEvacuated {
  sandbox_id: string;
  // `full` for a suspended sandbox's snapshot, `disk` for a stopped one's.
  artifact_kind: string;
  artifact_id: string;
}

export interface DrainPreview {
  node_id: string;
  evacuated: DrainPreviewEvacuated[];
  pending: DrainPreviewPending[];
  blocked: DrainPreviewBlocked[];
  verdict?: PreviewVerdict;
  checked_at?: string;
  reasons?: PreviewReason[];
  warm_pool_evictions?: number;
  orphan_inventory_coverage?: OrphanInventoryCoverage;
}

export function previewPath(nodeId: string): string {
  return `/v1/nodes/${encodeURIComponent(nodeId)}/drain-v2-preview`;
}

export type PreviewVerdict = 'clean' | 'not_clean' | 'unknown';

export type InventoryState = 'enumerated' | 'absent';

export interface OrphanInventoryCoverage {
  gateway_run_dirs: InventoryState;
  root_forward_chain: InventoryState;
}

export interface PreviewReason {
  code: string;
  source: 'node' | 'postgres' | 'api';
  sandbox_id?: string;
  detail?: string;
}

export interface Readiness {
  verdict: PreviewVerdict;
  checkedAt?: string;
  reasons: PreviewReason[];
  orphanInventoryCoverage?: OrphanInventoryCoverage;
}

// The waits a drain finishes through on its own: its own work (`moving`), and
// a running sandbox it holds until its deadline (`hold`).
const CLEARS = new Set(['moving', 'hold']);

// Whether a pending sandbox waits on something the drain doesn't drive, and
// can stall it if it doesn't clear: `external`, and any wait this console
// doesn't know, `unspecified` among them.
export function isWait(wait: DrainWait): boolean {
  return !CLEARS.has(wait);
}

function isPreviewReason(value: unknown): value is PreviewReason {
  if (typeof value !== 'object' || value === null) return false;
  const { code, source, sandbox_id, detail } = value as Partial<PreviewReason>;
  return typeof code === 'string' && code.length > 0 &&
    (source === 'api' || source === 'node' || source === 'postgres') &&
    (sandbox_id === undefined || typeof sandbox_id === 'string') &&
    (detail === undefined || typeof detail === 'string');
}

function orphanInventoryCoverage(value: unknown): OrphanInventoryCoverage | undefined {
  if (value === null || typeof value !== 'object') return;
  const { gateway_run_dirs, root_forward_chain } = value as Partial<OrphanInventoryCoverage>;
  if ((gateway_run_dirs === 'enumerated' || gateway_run_dirs === 'absent') &&
      (root_forward_chain === 'enumerated' || root_forward_chain === 'absent')) {
    return { gateway_run_dirs, root_forward_chain };
  }
}

// An old API can return 200 and an empty report. Only the explicit,
// structurally complete readiness response may render a green badge.
export function previewReadiness(value: unknown, failed = false): Readiness {
  const fields = (value && typeof value === 'object' ? value : {}) as Partial<DrainPreview>;
  const checkedAt = typeof fields.checked_at === 'string' && Number.isFinite(Date.parse(fields.checked_at))
    ? fields.checked_at : undefined;
  const reasons = Array.isArray(fields.reasons) ? fields.reasons.filter(isPreviewReason) : [];
  const coverage = orphanInventoryCoverage(fields.orphan_inventory_coverage);
  if (!checkedAt || !Array.isArray(fields.reasons) || reasons.length !== fields.reasons.length ||
      (fields.verdict !== 'clean' && fields.verdict !== 'not_clean' && fields.verdict !== 'unknown') ||
      (fields.verdict === 'clean' && reasons.length !== 0) ||
      (fields.verdict === 'not_clean' && reasons.length === 0) ||
      (!failed && fields.verdict !== 'unknown' && !coverage)) {
    return {
      verdict: 'unknown',
      reasons: failed ? reasons : [{ source: 'api', code: 'invalid_evidence', detail: 'The API did not return a complete readiness verdict.' }],
    };
  }
  return {
    verdict: failed ? 'unknown' : fields.verdict,
    checkedAt,
    reasons,
    ...(coverage ? { orphanInventoryCoverage: coverage } : {}),
  };
}

const ACTIVITY_CODES = new Set([
  'activation_in_flight', 'artifact_in_flight', 'recheck_required', 'lifecycle_settling', 'pool_claim_in_flight',
]);
const INCOMPLETE_CODES = new Set([
  'unsupported_version', 'missing_report', 'invalid_evidence', 'node_busy',
  'node_unreachable', 'node_read_failed', 'orphan_inventory_incomplete',
  'postgres_read_failed', 'evidence_limit', 'node_identity_changed',
  'drain_in_progress', 'non_v2_drain_in_progress', 'orphaned_seal',
]);

export function readinessSummary(result: Readiness): string | undefined {
  if (result.verdict === 'clean') return;
  if (result.verdict === 'unknown') {
    return !result.reasons.some(({ code }) => INCOMPLETE_CODES.has(code)) &&
      result.reasons.some(({ code }) => ACTIVITY_CODES.has(code))
      ? 'Activity in flight; recheck'
      : 'Could not verify readiness';
  }
  const counts = new Map<string, number>();
  const seen = new Set<string>();
  for (const { code, sandbox_id } of result.reasons) {
    if (sandbox_id !== undefined) {
      const key = JSON.stringify([code, sandbox_id]);
      if (seen.has(key)) continue;
      seen.add(key);
    }
    counts.set(code, (counts.get(code) ?? 0) + 1);
  }
  return [...counts].map(([code, count]) => `${count} ${code.replaceAll('_', ' ')}`).join(', ');
}

// What the pending sandboxes wait on, by wait, the most common first, then by
// name.
export function pendingCounts(pending: Pick<DrainPreviewPending, 'wait'>[]): [string, number][] {
  const counts = new Map<string, number>();
  for (const { wait } of pending) counts.set(wait, (counts.get(wait) ?? 0) + 1);
  return [...counts].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
}

export type PreviewFailureKind = 'unreachable' | 'unsupported' | 'busy' | 'draining' | 'orphaned_seal' | 'error';

export interface PreviewFailure {
  kind: PreviewFailureKind;
  message: string;
  // Every refusal `:drain` would give a v2 drain of the node, which the API
  // reports even when the node can't answer; empty when it has none, or
  // never got as far as reading them.
  refusals: string[];
}

export function failedReadiness(err: unknown): Readiness {
  const body = err && typeof err === 'object' && 'body' in err ? err.body : undefined;
  return previewReadiness(body, true);
}

// A failed preview read as the API answers it (`drain_preview.rs`): its
// `reason` tells a node that can't be reached (503) from one too old to preview,
// one busy with another preview (retry it), one a v2 drain holds (never
// previewed), and one sealed with no drain recorded (an orphaned seal); and
// `refusals` lists what `:drain` would refuse the node for. Anything else, a
// database timeout, a 404 or a network error among them, is an error with
// its message.
export function previewFailure(err: unknown): PreviewFailure {
  const { body, message } = (typeof err === 'object' && err !== null ? err : {}) as { body?: unknown; message?: unknown };
  const fields = body && typeof body === 'object' ? (body as Record<string, unknown>) : {};
  const refusals = Array.isArray(fields.refusals) ? fields.refusals.filter((r): r is string => typeof r === 'string') : [];
  const text = typeof message === 'string' && message ? message : 'Preview failed';
  switch (fields.reason) {
    case 'node_unreachable':
      return { kind: 'unreachable', message: text, refusals };
    case 'node_version_unsupported':
      return { kind: 'unsupported', message: `${text}. Upgrade the node's sandbox-manager and node-api to preview it.`, refusals };
    case 'node_busy':
      return { kind: 'busy', message: `${text}. Preview again in a few seconds.`, refusals };
    case 'drain_v2_in_progress':
      return { kind: 'draining', message: 'A v2 drain holds this node: its Drain progress panel shows what it finds.', refusals };
    case 'orphaned_seal':
      return { kind: 'orphaned_seal', message: text, refusals };
    default:
      return { kind: 'error', message: text, refusals };
  }
}

// The line a failed preview shows for its refusals: every one, since
// `:drain` names only the first it meets.
export function refusalsText(refusals: string[]): string | null {
  if (!refusals.length) return null;
  return `Whatever the node answers, :drain would refuse a v2 drain of it: ${refusals.join('; ')}`;
}

export function failureLabel(kind: PreviewFailureKind): string {
  switch (kind) {
    case 'unreachable':
      return 'unreachable';
    case 'unsupported':
      return 'version too old';
    case 'busy':
      return 'busy, retry';
    case 'draining':
      return 'v2 drain in progress';
    case 'orphaned_seal':
      return 'orphaned seal';
    default:
      return 'error';
  }
}

// The title of the panel's error box for a failed check.
export function failureTitle(kind: PreviewFailureKind): string {
  return `Could not check this node (${failureLabel(kind)})`;
}

export interface PreviewErrorBox {
  type: 'error' | 'warning';
  title: string;
  message: string;
  refusals: string | null;
}

export interface PreviewPanelView {
  // The badge's readiness, or null while a check runs or before one.
  readiness: Readiness | null;
  // Shown only for a check that failed; a 200, an `unknown` one included,
  // has its reasons and no error box.
  errorBox: PreviewErrorBox | null;
}

// What the node page's readiness panel shows for the last check: the
// answer's readiness, or a failed check's readiness and error box.
export function previewPanel(
  preview: DrainPreview | null,
  failure: PreviewFailure | null,
  failureReadiness: Readiness | null,
  loading = false,
): PreviewPanelView {
  const readiness = loading ? null : preview ? previewReadiness(preview) : failureReadiness;
  return {
    readiness,
    errorBox: failure ? {
      type: failure.kind === 'error' ? 'error' : 'warning',
      title: failureTitle(failure.kind),
      message: failure.message,
      refusals: refusalsText(failure.refusals),
    } : null,
  };
}

export type Settled<R> = { ok: true; value: R } | { ok: false; error: unknown };

// Run `run` over `items` with at most `limit` in flight, keeping the order of
// `items` in the result. `onSettled` sees each as it settles, with how many
// have. Once `signal` aborts, no further item starts, and each one not
// started settles as an error.
export async function runBounded<T, R>(
  items: T[],
  limit: number,
  run: (item: T) => Promise<R>,
  onSettled?: (index: number, result: Settled<R>, settled: number) => void,
  signal?: AbortSignal,
): Promise<Settled<R>[]> {
  const results: Settled<R>[] = new Array(items.length);
  let next = 0;
  let settled = 0;
  const settle = (index: number, result: Settled<R>) => {
    results[index] = result;
    settled += 1;
    onSettled?.(index, result, settled);
  };
  const worker = async () => {
    while (next < items.length) {
      const index = next;
      next += 1;
      if (signal?.aborted) {
        settle(index, { ok: false, error: new Error('cancelled') });
        continue;
      }
      try {
        settle(index, { ok: true, value: await run(items[index]) });
      } catch (error) {
        settle(index, { ok: false, error });
      }
    }
  };
  await Promise.all(Array.from({ length: Math.max(1, Math.min(limit, items.length)) }, worker));
  return results;
}

export interface PreviewRow {
  nodeId: string;
  readiness: Readiness;
  // Why the check failed, and what `:drain` would refuse; null when it
  // answered 200.
  failure: PreviewFailure | null;
}

// One row of the nodes list's results table. A failed check keeps the
// API's message and refusals beside its UNKNOWN readiness; a 200 `unknown`
// is an answer, with its reasons and no failure.
export function previewRow(node: { id: string }, result: Settled<DrainPreview>): PreviewRow {
  if (result.ok) {
    return { nodeId: node.id, readiness: previewReadiness(result.value), failure: null };
  }
  return {
    nodeId: node.id,
    readiness: failedReadiness(result.error),
    failure: previewFailure(result.error),
  };
}

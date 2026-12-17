// `GET /admin/api/v1/debug/sandbox/{uuid}`: everything the control plane's
// Postgres records about one sandbox, one section per source. A section that
// failed to load is `{ error, data: null }` instead of its data.

export type DebugSection<T> = T | { error: string; data: null };

export function sectionData<T>(section: DebugSection<T> | undefined): T | null {
  if (section === undefined || section === null) return null;
  if (typeof section === 'object' && 'error' in (section as object) && (section as { data?: unknown }).data === null) {
    return null;
  }
  return section as T;
}

export function sectionError(section: DebugSection<unknown> | undefined): string | null {
  if (section && typeof section === 'object' && 'error' in section && (section as { data?: unknown }).data === null) {
    return (section as { error: string }).error;
  }
  return null;
}

export interface DebugLifecycle {
  state: string;
  managed_by: string;
  name: string | null;
  user_id: string | null;
  org_id: string | null;
  last_used_at: string | null;
  created_at: string;
  updated_at: string;
}

export interface DebugPlacement {
  state: string;
  active_node_id: string | null;
  active_node_address: string | null;
  active_node_role: string | null;
  active_k8s_node_name: string | null;
  target_node_id: string | null;
  target_node_address: string | null;
  target_node_role: string | null;
  target_k8s_node_name: string | null;
  changed_at: string | null;
}

export interface DebugObserved {
  node_id: string | null;
  // The reporting node's address; absent on releases that do not report it.
  node_address?: string | null;
  k8s_node_name: string | null;
  status: string | null;
  pid: number | null;
  namespace: string | null;
  uptime: string | null;
  image_hash: string | null;
  disk_usage_bytes: number | null;
  failure_reason: string | null;
  network_tx_bytes: number | null;
  network_rx_bytes: number | null;
  missing_publish_count: number;
  network_policy_authority: string | null;
  auto_lifecycle_authority: string | null;
  observed_at: string;
}

export interface DebugResources {
  template_id: string | null;
  content_hash: string | null;
  vcpu: number | null;
  memory_mib: number | null;
  disk_mib: number | null;
  env: Record<string, unknown> | null;
  metadata: Record<string, unknown> | null;
  next_auto_event_at: number | null;
  network_policy_generation: number;
  snapshots_enabled_desired: boolean;
  observed: DebugObserved | null;
}

export interface DebugPod {
  id: string;
  generation: number;
  pod_name: string;
  pod_namespace: string;
  pod_uid: string | null;
  pod_ip: string | null;
  k8s_node_name: string | null;
  state: string;
  active: boolean;
  created_at: string;
  updated_at: string;
  terminated_at: string | null;
}

// Where a snapshot's data is held, from the placement read. `node_id` is set
// while a node holds a local copy (`node_local`, `both`).
export type DebugSnapshotLocation = 'node_local' | 'object_store' | 'both' | 'none';

export interface DebugSnapshotStorage {
  location: DebugSnapshotLocation;
  node_id: string | null;
}

export interface DebugSnapshot {
  // Absent when the placement read failed (see `storage_error`), when no
  // placement matches the snapshot, or on releases that do not report it.
  storage?: DebugSnapshotStorage;
  id: string;
  type: string;
  state: string;
  timestamp: string;
  source_node_id: string | null;
  label: string | null;
  retention_tier: string | null;
  size_bytes: number | null;
  template_id: string | null;
  content_hash: string | null;
  failure_reason: string | null;
}

export interface DebugSnapshotInventory {
  snapshot_id: string;
  type: string;
  state: string;
  timestamp: string | null;
  source_node_id: string | null;
  size_bytes: number;
  locations: unknown;
  observed_at: string;
}

export interface DebugPort {
  protocol: string;
  guest_port: number;
  visibility: string;
  source: string;
  desired_state: string;
  apply_state: string;
  last_error: string | null;
  last_observed_at: string | null;
}

export interface DebugTimelineEvent {
  at: string;
  kind: string;
  detail: Record<string, unknown>;
}

export interface DebugActiveQuarantine {
  quarantine_id: string;
  entered_at: string;
  updated_at: string;
  entered_from_lifecycle: string | null;
  source: string;
  reason_code: string;
  reason_message: string | null;
  next_action: string;
  next_action_after: string | null;
  attempt_count: number;
  last_error: string | null;
  last_observed_node_id: string | null;
}

export interface DebugQuarantineEvent {
  id: string;
  quarantine_id: string;
  occurred_at: string;
  source: string;
  action: string;
  reason_code: string | null;
  message: string | null;
  next_action: string | null;
  error: string | null;
}

// `history` is newest first, across episodes, capped by the API.
export interface DebugQuarantine {
  quarantined: boolean;
  active: DebugActiveQuarantine | null;
  history: DebugQuarantineEvent[];
}

// Whether the sandbox is quarantined, as far as its debug read says:
// `unknown` whenever the quarantine section, or the whole read, failed, so a
// failed read never reads as "not quarantined". Releases that do not report
// quarantine send no section, and the card is not shown.
export type QuarantineStatus = 'quarantined' | 'not-quarantined' | 'unknown';

export function quarantineStatus(section: DebugSection<DebugQuarantine>, readFailed = false): QuarantineStatus {
  if (readFailed) return 'unknown';
  if (sectionError(section) !== null) return 'unknown';
  const quarantine = sectionData(section);
  if (!quarantine) return 'unknown';
  return quarantine.quarantined || quarantine.active ? 'quarantined' : 'not-quarantined';
}

// Whether the page shows the Quarantine card: the server sends the section,
// and the sandbox is quarantined, the section or the read failed, or past
// episodes are listed.
export function quarantineCardShown(debug: SandboxDebug | null, readFailed: boolean): boolean {
  if (!debug || debug.quarantine === undefined) return false;
  const history = sectionData(debug.quarantine)?.history ?? [];
  return quarantineStatus(debug.quarantine, readFailed) !== 'not-quarantined' || history.length > 0;
}

export interface SandboxDebug {
  sandbox_id: string;
  fetched_at: string;
  lifecycle: DebugSection<DebugLifecycle>;
  placement: DebugSection<DebugPlacement>;
  resources: DebugSection<DebugResources>;
  pods: DebugSection<DebugPod[]>;
  snapshots: DebugSection<{ snapshots: DebugSnapshot[]; inventory: DebugSnapshotInventory[]; storage_error?: string }>;
  // Absent on releases that do not report quarantine.
  quarantine?: DebugSection<DebugQuarantine>;
  ports: DebugSection<DebugPort[]>;
  timeline: DebugSection<DebugTimelineEvent[]>;
}

// One line describing a timeline event's detail, most informative fields
// first. The keys are the ones the debug route's timeline source builds for
// each event (`crates/l40_api/api/src/routes/debug/sources/timeline.rs`).
const TIMELINE_DETAIL_KEYS = [
  'lifecycle', 'placement', 'status', 'state', 'pod_name', 'generation', 'k8s_node_name',
  'snapshot_type', 'retention_tier', 'size_bytes', 'disk_usage_bytes', 'failure_reason',
  'protocol', 'guest_port', 'visibility', 'desired_state', 'apply_state', 'last_error', 'last_bridge_status',
  'missing_publish_count',
];
const BYTE_KEYS = new Set(['size_bytes', 'disk_usage_bytes']);

export function summarizeTimelineDetail(event: DebugTimelineEvent): string {
  const detail = event.detail ?? {};
  const parts: string[] = [];
  for (const key of TIMELINE_DETAIL_KEYS) {
    const value = detail[key];
    if (value === null || value === undefined || value === '') continue;
    // A node that never missed a report is not news.
    if (key === 'missing_publish_count' && Number(value) === 0) continue;
    parts.push(`${key.replace(/_/g, ' ')}: ${BYTE_KEYS.has(key) ? formatBytes(Number(value)) : String(value)}`);
  }
  return parts.join(' · ');
}

// Events newest first; the API already orders them, but merge order across
// sources with equal timestamps is not guaranteed.
export function sortedTimeline(events: DebugTimelineEvent[]): DebugTimelineEvent[] {
  return [...events].sort((a, b) => Date.parse(b.at) - Date.parse(a.at));
}

export function formatBytes(n: number | null | undefined): string {
  if (n === null || n === undefined || Number.isNaN(n)) return '—';
  if (n >= 1e9) return `${(n / 1e9).toFixed(1)} GB`;
  if (n >= 1e6) return `${(n / 1e6).toFixed(1)} MB`;
  if (n >= 1e3) return `${(n / 1e3).toFixed(1)} KB`;
  return `${n} B`;
}

// A short duration such as "5m" or "3d"; a negative one reads "0s".
export function formatDurationMs(durationMs: number): string {
  const seconds = Math.max(0, Math.floor(durationMs / 1000));
  if (seconds < 60) return `${seconds}s`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  if (hours < 48) return `${hours}h`;
  return `${Math.floor(hours / 24)}d`;
}

// A short age such as "5m" or "3d" for a timestamp relative to `nowMs`.
export function formatAge(value: string | null | undefined, nowMs: number): string {
  if (!value) return '—';
  const at = Date.parse(value);
  if (!Number.isFinite(at)) return '—';
  return formatDurationMs(nowMs - at);
}

// Metadata values are usually strings; anything else renders as compact JSON.
export function formatMetadataValue(value: unknown): string {
  return typeof value === 'string' ? value : JSON.stringify(value);
}

// Merge operation pages read under different target IDs: one row per
// operation, newest first, at most `limit`.
export function mergeOperationPages<T extends { id: string; created_at: string }>(
  pages: T[][],
  limit: number,
): { operations: T[]; more: boolean } {
  const seen = new Set<string>();
  const merged: T[] = [];
  for (const op of pages.flatMap((page) => page.slice(0, limit))) {
    if (seen.has(op.id)) continue;
    seen.add(op.id);
    merged.push(op);
  }
  merged.sort((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at) || b.id.localeCompare(a.id));
  return {
    operations: merged.slice(0, limit),
    more: merged.length > limit || pages.some((page) => page.length > limit),
  };
}

const SNAPSHOT_LOCATION_LABELS: Record<DebugSnapshotLocation, string> = {
  node_local: 'node-local',
  object_store: 'object store',
  both: 'node-local and object store',
  none: 'none',
};

export function snapshotStorageLabel(storage: DebugSnapshotStorage | undefined): string | null {
  if (!storage) return null;
  const label = SNAPSHOT_LOCATION_LABELS[storage.location] ?? storage.location;
  return storage.node_id && (storage.location === 'node_local' || storage.location === 'both')
    ? `${label} (node ${storage.node_id})`
    : label;
}

// The debug route names a snapshot by its bare UUID; the snapshot APIs by
// `snap_<uuid>`. Both reduce to the same key.
export function snapshotKey(id: string): string {
  return id.replace(/^[a-z]+_/, '').replace(/-/g, '').toLowerCase();
}

export function snapshotStorageById(snapshots: DebugSnapshot[]): Map<string, DebugSnapshotStorage> {
  const byId = new Map<string, DebugSnapshotStorage>();
  for (const snapshot of snapshots) {
    if (snapshot.storage) byId.set(snapshotKey(snapshot.id), snapshot.storage);
  }
  return byId;
}

// The variable names of a sandbox's environment, the only part the console
// shows: values can hold credentials. Older releases send `{ NAME: "value" }`,
// newer ones `{ NAME: null }`; anything but an object has no names.
export function envNames(env: unknown): string[] {
  if (!env || typeof env !== 'object' || Array.isArray(env)) return [];
  return Object.keys(env).sort();
}

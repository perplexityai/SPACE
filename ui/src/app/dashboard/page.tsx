import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Link } from 'wouter';
import { Button, Tooltip } from 'antd';
import {
  IconActivity,
  IconAlertCircle,
  IconAlertTriangle,
  IconArrowUpRight,
  IconBox,
  IconCheck,
  IconClock,
  IconFlame,
  IconRefresh,
  IconServer2,
  IconShieldLock,
  IconX,
} from '@tabler/icons-react';
import { adminApi } from '@/lib/api';
import { runBounded } from '@/lib/drain-preview';
import { heartbeat as nodeHeartbeat } from '@/lib/node-drain';
import {
  fillOccupancy,
  occupancyPath,
  settleOccupancy,
  type RowOccupancy,
} from '@/lib/node-occupancy';
import {
  getConsoleSandboxList,
  getSpacedVersionCounts,
  type AdminOperationRecord,
} from '@/lib/public-api';
import { publicSandboxIdFromAny } from '@/lib/sandbox-id';
import { SANDBOX_LIFECYCLE_STATES } from '@/lib/sandbox-lifecycle';
import {
  isFailedOrQuarantinedSandbox,
  mergeAttentionResponse,
} from '@/lib/sandbox-list';
import {
  parseServerSpacedCounts,
  spacedCountsFromServer,
  type SpacedCounts,
} from '@/lib/spaced-counts';
import {
  MetricCard,
  PageHeader,
  SectionPanel,
  StatusPill,
  type SemanticTone,
} from '@/components/ui-primitives';
import type {
  AdminNodeResponse,
  ClusterPoolConfig,
  Sandbox,
  WarmPoolPolicy,
} from '@/lib/types';

interface AuditEvent {
  id: string;
  actor_user_id: string | null;
  actor_org_id: string | null;
  actor_email: string | null;
  method: string;
  path: string;
  status_code: number;
  success: boolean;
  duration_ms: number | null;
  created_at: string;
}

interface FeedState<T> {
  data: T;
  loading: boolean;
  loaded: boolean;
  lastSuccessAt: number | null;
  error: string | null;
}

interface AttentionFeedData {
  sandboxes: Sandbox[];
  hasMore: boolean;
  mode: 'paged' | 'sampled';
}

type OpStateKey = 'failed' | 'expired' | 'running' | 'queued';

const OP_STATES: readonly OpStateKey[] = ['failed', 'expired', 'running', 'queued'];

interface OpStateBucket {
  rows: AdminOperationRecord[];
  overflow: boolean;
  loading: boolean;
  lastSuccessAt: number | null;
  error: string | null;
}

type OperationBuckets = Record<OpStateKey, OpStateBucket>;

const OPS_OVERFLOW_CAP = 25;
const OPS_QUERY_LIMIT = OPS_OVERFLOW_CAP + 1;
const ATTENTION_QUERY = 'cursor=&limit=25&lifecycle=failed,quarantined';
const OVERVIEW_REQUEST_TIMEOUT_MS = 15_000;
const ACTIVE_FLEET_STATUSES = SANDBOX_LIFECYCLE_STATES.filter(
  (state) => state !== 'failed' && state !== 'suspended',
).join(',');

function initialOpBuckets(): OperationBuckets {
  const empty = (): OpStateBucket => ({
    rows: [],
    overflow: false,
    loading: true,
    lastSuccessAt: null,
    error: null,
  });
  return {
    failed: empty(),
    expired: empty(),
    running: empty(),
    queued: empty(),
  };
}

function fetchWithTimeout<T>(
  parentSignal: AbortSignal,
  run: (signal: AbortSignal) => Promise<T>,
  timeoutMs: number = OVERVIEW_REQUEST_TIMEOUT_MS,
): Promise<T> {
  if (parentSignal.aborted) {
    return Promise.reject(new DOMException('Request aborted', 'AbortError'));
  }
  const controller = new AbortController();
  let timedOut = false;
  const onParentAbort = () => controller.abort();
  parentSignal.addEventListener('abort', onParentAbort, { once: true });
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, timeoutMs);

  return run(controller.signal)
    .catch((err) => {
      if (timedOut) {
        throw new Error(`Request timed out after ${Math.round(timeoutMs / 1000)}s`);
      }
      throw err;
    })
    .finally(() => {
      clearTimeout(timer);
      parentSignal.removeEventListener('abort', onParentAbort);
    });
}

function initialFeed<T>(data: T): FeedState<T> {
  return { data, loading: true, loaded: false, lastSuccessAt: null, error: null };
}

function formatCompactNumber(value: number): string {
  return new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 }).format(value);
}

function formatRelativeTime(iso: string | null | undefined, nowMs: number = Date.now()): string {
  if (!iso) return '-';
  const ts = new Date(iso).getTime();
  if (!Number.isFinite(ts)) return '-';
  const diffSec = Math.max(0, Math.round((nowMs - ts) / 1000));
  if (diffSec < 60) return `${diffSec}s ago`;
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) return `${diffMin}m ago`;
  const diffHr = Math.floor(diffMin / 60);
  if (diffHr < 24) return `${diffHr}h ago`;
  const diffDay = Math.floor(diffHr / 24);
  return `${diffDay}d ago`;
}

function compareOpRecencyDesc(a: AdminOperationRecord, b: AdminOperationRecord): number {
  const diff = new Date(b.created_at).getTime() - new Date(a.created_at).getTime();
  if (diff !== 0) return diff;
  return b.id.localeCompare(a.id);
}

function formatOpCount(count: number, overflow: boolean): string {
  return overflow ? `${OPS_OVERFLOW_CAP}+` : formatCompactNumber(count);
}

function isDrainActive(phase: string | null | undefined): boolean {
  if (!phase) return false;
  const p = phase.toLowerCase();
  return p !== 'none' && p !== 'idle' && p !== 'completed' && p !== 'terminated';
}

function isWorkerNode(node: AdminNodeResponse): boolean {
  const role = (node.role ?? '').toLowerCase();
  return role === '' || role === 'worker' || role === 'sandbox' || role === 'compute';
}

interface NodeHealthSummary {
  label: string;
  tone: SemanticTone;
  severity: number;
  category: 'unreachable' | 'drain_error' | 'quarantined' | 'draining' | 'stale' | 'unhealthy' | 'cordoned' | 'ready';
}

function classifyNodeHealth(node: AdminNodeResponse, nowMs: number): NodeHealthSummary {
  const isCluster = (node.role ?? '').toLowerCase() === 'cluster';
  const hb = isCluster ? null : nodeHeartbeat(node, nowMs);
  const quarantinedSlots = node.network_slots?.quarantined ?? 0;

  if (!isCluster && (node.status?.reachable === false || (node.status === null && hb?.state === 'no-status'))) {
    return { label: 'Unreachable', tone: 'negative', severity: 0, category: 'unreachable' };
  }
  if (node.drain_last_error || node.reconcile_trigger?.dead_at) {
    return { label: 'Drain error', tone: 'negative', severity: 1, category: 'drain_error' };
  }
  if (quarantinedSlots > 0) {
    return {
      label: `${quarantinedSlots} slot${quarantinedSlots === 1 ? '' : 's'} quarantined`,
      tone: 'negative',
      severity: 2,
      category: 'quarantined',
    };
  }
  if (isDrainActive(node.drain_phase)) {
    return {
      label: node.drain_phase ? `Draining (${node.drain_phase})` : 'Draining',
      tone: 'warning',
      severity: 3,
      category: 'draining',
    };
  }
  if (!isCluster && (hb?.state === 'stale' || node.status?.stale)) {
    return { label: 'Stale heartbeat', tone: 'warning', severity: 4, category: 'stale' };
  }
  if (!isCluster && node.status?.health?.healthy === false) {
    return { label: 'Unhealthy', tone: 'negative', severity: 5, category: 'unhealthy' };
  }
  if (node.cordoned || (node.scheduling_status ?? '').toLowerCase() === 'cordoned') {
    return { label: 'Cordoned', tone: 'warning', severity: 6, category: 'cordoned' };
  }
  return {
    label: isCluster ? 'Cluster' : 'Ready',
    tone: isCluster ? 'neutral' : 'positive',
    severity: 7,
    category: 'ready',
  };
}

function operationSortPriority(state: AdminOperationRecord['state']): number {
  if (state === 'failed' || state === 'expired') return 0;
  if (state === 'running') return 1;
  if (state === 'queued') return 2;
  return 3;
}

function operationToneAndIcon(state: AdminOperationRecord['state']): {
  tone: SemanticTone;
  icon: React.ReactNode;
} {
  switch (state) {
    case 'failed':
    case 'expired':
      return { tone: 'negative', icon: <IconX size={12} stroke={2} /> };
    case 'running':
      return { tone: 'accent', icon: <IconActivity size={12} stroke={2} /> };
    case 'queued':
      return { tone: 'warning', icon: <IconClock size={12} stroke={2} /> };
    case 'succeeded':
      return { tone: 'positive', icon: <IconCheck size={12} stroke={2} /> };
    default:
      return { tone: 'neutral', icon: <IconAlertCircle size={12} stroke={2} /> };
  }
}

function formatOperationTarget(op: AdminOperationRecord): { label: string; href: string | null } {
  const targetType = (op.target_type ?? '').toLowerCase();
  const targetId = op.target_id?.trim() ?? '';

  if (targetId && (targetType === 'sandbox' || targetId.startsWith('sbx_'))) {
    const publicId = publicSandboxIdFromAny(targetId) ?? targetId;
    return {
      label: publicId,
      href: `/dashboard/sandboxes/${encodeURIComponent(publicId)}`,
    };
  }
  if (targetId && targetType === 'node') {
    return {
      label: targetId.length > 14 ? `${targetId.slice(0, 12)}...` : targetId,
      href: `/dashboard/nodes/${encodeURIComponent(targetId)}`,
    };
  }
  if (targetId && targetType === 'template') {
    return { label: targetId, href: '/dashboard/templates' };
  }
  if (targetId && (targetType === 'org' || targetType === 'organization')) {
    return { label: targetId, href: `/dashboard/orgs/${encodeURIComponent(targetId)}` };
  }
  if (targetId) {
    return {
      label: targetId.length > 20 ? `${targetId.slice(0, 18)}...` : targetId,
      href: null,
    };
  }
  return { label: op.id.slice(0, 16), href: null };
}

function extractOperationDetail(op: AdminOperationRecord): string {
  if (op.terminal_error_code) return op.terminal_error_code;
  if (op.terminal_error && typeof op.terminal_error === 'object') {
    const rec = op.terminal_error as Record<string, unknown>;
    if (typeof rec.message === 'string' && rec.message.trim()) return rec.message.trim();
    if (typeof rec.code === 'string' && rec.code.trim()) return rec.code.trim();
  }
  if (typeof op.terminal_error === 'string' && op.terminal_error.trim()) {
    return op.terminal_error.trim();
  }
  if (op.progress_message && op.progress_message.trim()) return op.progress_message.trim();
  return '-';
}

function sandboxStateTone(state: string | null | undefined): SemanticTone {
  const s = (state ?? '').toLowerCase();
  if (s === 'failed' || s === 'error') return 'negative';
  if (s === 'quarantined') return 'warning';
  if (s === 'started' || s === 'running') return 'positive';
  return 'neutral';
}

function auditMethodTone(method: string): SemanticTone {
  const m = method.toUpperCase();
  if (m === 'DELETE') return 'negative';
  if (m === 'POST' || m === 'PUT' || m === 'PATCH') return 'accent';
  return 'neutral';
}

function errorMessage(err: unknown, fallback: string): string {
  return err instanceof Error && err.message ? err.message : fallback;
}

export default function DashboardOverviewPage() {
  const requestId = useRef(0);
  const abortRef = useRef<AbortController | null>(null);
  const hasPagedAttentionSuccessRef = useRef(false);
  const [refreshing, setRefreshing] = useState(false);
  const [updatedAt, setUpdatedAt] = useState<number | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());

  const [attention, setAttention] = useState<FeedState<AttentionFeedData>>(() =>
    initialFeed<AttentionFeedData>({ sandboxes: [], hasMore: false, mode: 'paged' }),
  );
  const [nodes, setNodes] = useState<FeedState<AdminNodeResponse[]>>(() =>
    initialFeed<AdminNodeResponse[]>([]),
  );
  const [fleetCounts, setFleetCounts] = useState<FeedState<SpacedCounts | null>>(() =>
    initialFeed<SpacedCounts | null>(null),
  );
  const [watchlistOccupancy, setWatchlistOccupancy] = useState<Record<string, RowOccupancy>>({});
  const watchlistOccupancyAbortRef = useRef<AbortController | null>(null);
  const [opBuckets, setOpBuckets] = useState<OperationBuckets>(() => initialOpBuckets());
  const [warmPools, setWarmPools] = useState<FeedState<ClusterPoolConfig[]>>(() =>
    initialFeed<ClusterPoolConfig[]>([]),
  );
  const [warmPoolPolicies, setWarmPoolPolicies] = useState<FeedState<WarmPoolPolicy[]>>(() =>
    initialFeed<WarmPoolPolicy[]>([]),
  );
  const [auditEvents, setAuditEvents] = useState<FeedState<AuditEvent[]>>(() =>
    initialFeed<AuditEvent[]>([]),
  );

  const loadAll = useCallback(async () => {
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;
    const { signal } = controller;

    const current = ++requestId.current;
    setRefreshing(true);
    let anySucceeded = false;

    setOpBuckets((prev) => ({
      failed: { ...prev.failed, loading: true },
      expired: { ...prev.expired, loading: true },
      running: { ...prev.running, loading: true },
      queued: { ...prev.queued, loading: true },
    }));

    const opTasks = OP_STATES.map((state) =>
      fetchWithTimeout(signal, (reqSignal) =>
        adminApi.get<AdminOperationRecord[]>(
          `/v1/operations?state=${state}&limit=${OPS_QUERY_LIMIT}`,
          { signal: reqSignal },
        ),
      )
        .then((res) => {
          if (current !== requestId.current) return;
          anySucceeded = true;
          const rows = Array.isArray(res) ? res : [];
          setOpBuckets((prev) => ({
            ...prev,
            [state]: {
              rows: rows.slice(0, OPS_OVERFLOW_CAP),
              overflow: rows.length > OPS_OVERFLOW_CAP,
              loading: false,
              lastSuccessAt: Date.now(),
              error: null,
            },
          }));
        })
        .catch((err: unknown) => {
          if (current !== requestId.current) return;
          setOpBuckets((prev) => ({
            ...prev,
            [state]: {
              ...prev[state],
              loading: false,
              error: errorMessage(err, `Failed to load ${state} operations`),
            },
          }));
        }),
    );

    const tasks = [
      fetchWithTimeout(signal, (reqSignal) =>
        getConsoleSandboxList(ATTENTION_QUERY, reqSignal),
      )
        .then((res) => {
          if (current !== requestId.current) return;
          const retainedStaleSample = res.mode === 'sampled' && hasPagedAttentionSuccessRef.current;
          if (!retainedStaleSample) {
            anySucceeded = true;
            if (res.mode === 'paged') hasPagedAttentionSuccessRef.current = true;
          }
          setAttention((prev) => {
            const prior = prev.lastSuccessAt !== null ? prev.data : null;
            const merged = mergeAttentionResponse(prior, res);
            if (merged.retainedStale) {
              return {
                ...prev,
                loading: false,
                loaded: true,
                error: merged.error,
              };
            }
            return {
              data: merged.data,
              loading: false,
              loaded: true,
              lastSuccessAt: Date.now(),
              error: null,
            };
          });
        })
        .catch((err: unknown) => {
          if (current !== requestId.current) return;
          setAttention((prev) => ({
            ...prev,
            loading: false,
            loaded: true,
            error: errorMessage(err, 'Failed to load failed & quarantined sandboxes'),
          }));
        }),

      fetchWithTimeout(signal, (reqSignal) =>
        adminApi.get<AdminNodeResponse[]>('/v1/nodes?include_occupancy=false', { signal: reqSignal }),
      )
        .then((res) => {
          if (current !== requestId.current) return;
          anySucceeded = true;
          setNodes({
            data: Array.isArray(res) ? res : [],
            loading: false,
            loaded: true,
            lastSuccessAt: Date.now(),
            error: null,
          });
        })
        .catch((err: unknown) => {
          if (current !== requestId.current) return;
          setNodes((prev) => ({
            ...prev,
            loading: false,
            loaded: true,
            error: errorMessage(err, 'Failed to load fleet nodes'),
          }));
        }),

      fetchWithTimeout(signal, (reqSignal) => getSpacedVersionCounts(reqSignal))
        .then((res) => {
          if (current !== requestId.current) return;
          const groups = parseServerSpacedCounts(res);
          if (!groups) {
            setFleetCounts((prev) => ({
              ...prev,
              loading: false,
              loaded: true,
              error: 'Unexpected sandbox count response',
            }));
            return;
          }
          anySucceeded = true;
          setFleetCounts({
            data: spacedCountsFromServer(groups),
            loading: false,
            loaded: true,
            lastSuccessAt: Date.now(),
            error: null,
          });
        })
        .catch((err: unknown) => {
          if (current !== requestId.current) return;
          setFleetCounts((prev) => ({
            ...prev,
            loading: false,
            loaded: true,
            error: errorMessage(err, 'Failed to load cluster sandbox counts'),
          }));
        }),

      ...opTasks,

      fetchWithTimeout(signal, (reqSignal) =>
        adminApi.get<ClusterPoolConfig[]>('/v1/warm-pools', { signal: reqSignal }),
      )
        .then((res) => {
          if (current !== requestId.current) return;
          anySucceeded = true;
          setWarmPools({
            data: Array.isArray(res) ? res : [],
            loading: false,
            loaded: true,
            lastSuccessAt: Date.now(),
            error: null,
          });
        })
        .catch((err: unknown) => {
          if (current !== requestId.current) return;
          setWarmPools((prev) => ({
            ...prev,
            loading: false,
            loaded: true,
            error: errorMessage(err, 'Failed to load warm pools'),
          }));
        }),

      fetchWithTimeout(signal, (reqSignal) =>
        adminApi.get<WarmPoolPolicy[]>('/v1/warm-pool-policies', { signal: reqSignal }),
      )
        .then((res) => {
          if (current !== requestId.current) return;
          anySucceeded = true;
          setWarmPoolPolicies({
            data: Array.isArray(res) ? res : [],
            loading: false,
            loaded: true,
            lastSuccessAt: Date.now(),
            error: null,
          });
        })
        .catch((err: unknown) => {
          if (current !== requestId.current) return;
          setWarmPoolPolicies((prev) => ({
            ...prev,
            loading: false,
            loaded: true,
            error: errorMessage(err, 'Failed to load warm pool policies'),
          }));
        }),

      fetchWithTimeout(signal, (reqSignal) =>
        adminApi.get<{ events?: AuditEvent[] } | AuditEvent[]>('/v1/audit-events?limit=8', { signal: reqSignal }),
      )
        .then((res) => {
          if (current !== requestId.current) return;
          anySucceeded = true;
          const rows = Array.isArray(res) ? res : Array.isArray(res?.events) ? res.events : [];
          setAuditEvents({
            data: rows.slice(0, 8),
            loading: false,
            loaded: true,
            lastSuccessAt: Date.now(),
            error: null,
          });
        })
        .catch((err: unknown) => {
          if (current !== requestId.current) return;
          setAuditEvents((prev) => ({
            ...prev,
            loading: false,
            loaded: true,
            error: errorMessage(err, 'Failed to load control-plane audit events'),
          }));
        }),
    ];

    await Promise.allSettled(tasks);
    if (current === requestId.current) {
      const completedAt = Date.now();
      setNowMs(completedAt);
      if (anySucceeded) {
        setUpdatedAt(completedAt);
      }
      setRefreshing(false);
    }
  }, []);

  useEffect(() => {
    void loadAll();
    return () => {
      abortRef.current?.abort();
    };
  }, [loadAll]);

  useEffect(() => {
    const interval = setInterval(() => {
      setNowMs(Date.now());
    }, 15_000);

    let nextDeadline = Infinity;
    for (const node of nodes.data) {
      if ((node.role ?? '').toLowerCase() === 'cluster') continue;
      const staleAfter = node.status?.stale_after ? new Date(node.status.stale_after).getTime() : Number.NaN;
      if (Number.isFinite(staleAfter) && staleAfter > nowMs && staleAfter < nextDeadline) {
        nextDeadline = staleAfter;
      }
    }
    const deadlineTimer = Number.isFinite(nextDeadline)
      ? setTimeout(() => setNowMs(Date.now()), Math.max(250, nextDeadline - Date.now() + 50))
      : null;

    return () => {
      clearInterval(interval);
      if (deadlineTimer !== null) clearTimeout(deadlineTimer);
    };
  }, [nodes.data, nowMs]);

  const fleetMetrics = useMemo(() => {
    let activeTotal = 0;
    let localSnapshotsTotal = 0;
    let occupancyCountedNodes = 0;
    let occupancyUnavailableNodes = 0;

    const allNodes = nodes.data;
    const workerNodes = allNodes.filter(isWorkerNode);
    const evaluatedWorkers = workerNodes;

    let readyWorkers = 0;
    let drainingCount = 0;
    let cordonedCount = 0;
    let staleCount = 0;
    let unreachableCount = 0;
    let errorCount = 0;

    for (const node of allNodes) {
      if (node.occupancy_unavailable || typeof node.sandboxes_active !== 'number') {
        occupancyUnavailableNodes += 1;
      } else {
        activeTotal += node.sandboxes_active;
        occupancyCountedNodes += 1;
      }
      if (!node.occupancy_unavailable && typeof node.sandboxes_local_snapshots === 'number') {
        localSnapshotsTotal += node.sandboxes_local_snapshots;
      }
    }

    const occupancyStatus: 'complete' | 'partial' | 'unavailable' =
      allNodes.length === 0
        ? 'complete'
        : occupancyCountedNodes === 0
          ? 'unavailable'
          : occupancyUnavailableNodes > 0
            ? 'partial'
            : 'complete';

    for (const node of evaluatedWorkers) {
      const health = classifyNodeHealth(node, nowMs);
      if (health.category === 'ready') readyWorkers += 1;
      else if (health.category === 'draining') drainingCount += 1;
      else if (health.category === 'cordoned') cordonedCount += 1;
      else if (health.category === 'stale') staleCount += 1;
      else if (health.category === 'unreachable') unreachableCount += 1;
      else errorCount += 1;
    }

    const watchlist = [...allNodes]
      .map((node) => ({ node, health: classifyNodeHealth(node, nowMs) }))
      .sort((a, b) => {
        if (a.health.severity !== b.health.severity) return a.health.severity - b.health.severity;
        return (b.node.sandboxes_active ?? 0) - (a.node.sandboxes_active ?? 0);
      });

    const degradedWatchlist = watchlist.filter((item) => item.health.category !== 'ready');
    const displayedNodes = (degradedWatchlist.length > 0 ? degradedWatchlist : watchlist).slice(0, 8);

    const breakdownParts: string[] = [];
    if (unreachableCount > 0) breakdownParts.push(`${unreachableCount} unreachable`);
    if (errorCount > 0) breakdownParts.push(`${errorCount} degraded`);
    if (drainingCount > 0) breakdownParts.push(`${drainingCount} draining`);
    if (staleCount > 0) breakdownParts.push(`${staleCount} stale`);
    if (cordonedCount > 0) breakdownParts.push(`${cordonedCount} cordoned`);

    return {
      activeTotal,
      localSnapshotsTotal,
      occupancyCountedNodes,
      occupancyUnavailableNodes,
      occupancyStatus,
      workerTotal: evaluatedWorkers.length,
      totalNodes: allNodes.length,
      readyWorkers,
      unreachableCount,
      errorCount,
      drainingCount,
      staleCount,
      cordonedCount,
      breakdownText:
        breakdownParts.length > 0
          ? breakdownParts.join(' · ')
          : evaluatedWorkers.length === 0
            ? 'No worker nodes registered'
            : 'All workers ready',
      degradedCount: degradedWatchlist.length,
      displayedNodes,
    };
  }, [nodes.data, nowMs]);

  const watchlistTargetIds = useMemo(
    () =>
      fleetMetrics.displayedNodes
        .filter(({ node }) => (node.role ?? '').toLowerCase() !== 'cluster')
        .map(({ node }) => node.id),
    [fleetMetrics.displayedNodes],
  );
  const watchlistTargetKey = watchlistTargetIds.join(',');

  useEffect(() => {
    watchlistOccupancyAbortRef.current?.abort();
    if (!nodes.lastSuccessAt || !watchlistTargetKey) return;
    const ids = watchlistTargetKey.split(',');
    const controller = new AbortController();
    watchlistOccupancyAbortRef.current = controller;
    void fillOccupancy(
      ids,
      (nodeId) =>
        fetchWithTimeout(controller.signal, (reqSignal) =>
          adminApi.get<AdminNodeResponse>(occupancyPath(nodeId), {
            signal: reqSignal,
          }),
        ),
      (nodeId, result) => {
        const atMs = Date.now();
        setWatchlistOccupancy((prev) => ({
          ...prev,
          [nodeId]: settleOccupancy(prev[nodeId], result, atMs),
        }));
      },
      runBounded,
      controller.signal,
    ).catch(() => {});
    return () => {
      controller.abort();
    };
  }, [nodes.lastSuccessAt, watchlistTargetKey]);

  const attentionMetrics = useMemo(() => {
    const hasSuccess = attention.lastSuccessAt !== null;
    const isStale = attention.error !== null && hasSuccess;
    const count = attention.data.sandboxes.length;
    const hasMore = attention.data.mode === 'paged' && attention.data.hasMore;
    const isSampled = attention.data.mode === 'sampled';
    const moreCountLabel = count > 0 ? `${formatCompactNumber(count)}+` : 'More';
    const displayValue = !hasSuccess
      ? '-'
      : isSampled
        ? `${formatCompactNumber(count)} (sample)`
        : hasMore
          ? moreCountLabel
          : formatCompactNumber(count);
    const tone: 'positive' | 'negative' | 'warning' | 'neutral' = !hasSuccess
      ? 'neutral'
      : count > 0 || hasMore
        ? 'negative'
        : isSampled || isStale
          ? 'warning'
          : 'positive';
    const meta = !hasSuccess
      ? (attention.error ?? 'Loading failed & quarantined sandboxes...')
      : isStale
        ? `Stale · ${attention.error}`
        : isSampled
          ? 'Incomplete sample of newest 25 sandboxes'
          : hasMore
            ? `Showing newest ${moreCountLabel} failed & quarantined (more available)`
            : 'Across cluster (server-filtered)';

    return {
      hasSuccess,
      isStale,
      isSampled,
      count,
      hasMore,
      moreCountLabel,
      displayValue,
      tone,
      meta,
      topSandboxes: attention.data.sandboxes.slice(0, 8),
    };
  }, [attention]);

  const operationMetrics = useMemo(() => {
    const failedBucket = opBuckets.failed;
    const expiredBucket = opBuckets.expired;
    const runningBucket = opBuckets.running;
    const queuedBucket = opBuckets.queued;

    const unavailableStates = OP_STATES.filter(
      (state) => opBuckets[state].lastSuccessAt === null && opBuckets[state].error !== null,
    );
    const staleStates = OP_STATES.filter(
      (state) => opBuckets[state].lastSuccessAt !== null && opBuckets[state].error !== null,
    );
    const pendingStates = OP_STATES.filter(
      (state) => opBuckets[state].lastSuccessAt === null && opBuckets[state].error === null && opBuckets[state].loading,
    );

    const hasSuccess = OP_STATES.some((state) => opBuckets[state].lastSuccessAt !== null);
    const allFailedWithoutSuccess = unavailableStates.length === OP_STATES.length;
    const firstError =
      OP_STATES.map((state) => opBuckets[state].error).find((e): e is string => Boolean(e)) ?? null;

    const failedAvailable = failedBucket.lastSuccessAt !== null;
    const expiredAvailable = expiredBucket.lastSuccessAt !== null;
    const runningAvailable = runningBucket.lastSuccessAt !== null;
    const queuedAvailable = queuedBucket.lastSuccessAt !== null;

    // Deduplicate across all 4 state buckets by op.id so an operation that
    // transitioned between states while separate queries were in flight is never
    // rendered twice; prefer terminal fault states ahead of running ahead of queued.
    const deduped = new Map<string, AdminOperationRecord>();
    const consider = (op: AdminOperationRecord) => {
      const existing = deduped.get(op.id);
      if (!existing) {
        deduped.set(op.id, op);
        return;
      }
      const nextPrio = operationSortPriority(op.state);
      const prevPrio = operationSortPriority(existing.state);
      if (nextPrio < prevPrio || (nextPrio === prevPrio && compareOpRecencyDesc(op, existing) < 0)) {
        deduped.set(op.id, op);
      }
    };
    for (const state of OP_STATES) {
      if (opBuckets[state].lastSuccessAt !== null) {
        for (const op of opBuckets[state].rows) {
          consider(op);
        }
      }
    }

    const failedAll: AdminOperationRecord[] = [];
    const runningAll: AdminOperationRecord[] = [];
    const queuedAll: AdminOperationRecord[] = [];
    let failedOnlyCount = 0;
    let expiredOnlyCount = 0;

    for (const op of deduped.values()) {
      if (op.state === 'failed') {
        failedAll.push(op);
        failedOnlyCount += 1;
      } else if (op.state === 'expired') {
        failedAll.push(op);
        expiredOnlyCount += 1;
      } else if (op.state === 'running') {
        runningAll.push(op);
      } else if (op.state === 'queued') {
        queuedAll.push(op);
      }
    }

    failedAll.sort((a, b) => {
      const pDiff = operationSortPriority(a.state) - operationSortPriority(b.state);
      if (pDiff !== 0) return pDiff;
      return compareOpRecencyDesc(a, b);
    });
    runningAll.sort(compareOpRecencyDesc);
    queuedAll.sort(compareOpRecencyDesc);

    const failedOverflow =
      failedBucket.overflow || expiredBucket.overflow || failedAll.length > OPS_OVERFLOW_CAP;
    const runningOverflow = runningBucket.overflow || runningAll.length > OPS_OVERFLOW_CAP;
    const queuedOverflow = queuedBucket.overflow || queuedAll.length > OPS_OVERFLOW_CAP;

    const failed = failedAll.slice(0, OPS_OVERFLOW_CAP);
    const running = runningAll.slice(0, OPS_OVERFLOW_CAP);
    const queued = queuedAll.slice(0, OPS_OVERFLOW_CAP);

    const failedCount = failed.length;
    const runningCount = running.length;
    const queuedCount = queued.length;
    const hasFailures = failedCount > 0 || failedOverflow;
    const faultsIncomplete = !failedAvailable || !expiredAvailable;
    const anyDegraded = unavailableStates.length > 0 || staleStates.length > 0;

    const inFlight = [...running, ...queued].sort((a, b) => {
      const pDiff = operationSortPriority(a.state) - operationSortPriority(b.state);
      if (pDiff !== 0) return pDiff;
      return compareOpRecencyDesc(a, b);
    });

    const maxRows = 10;
    const failedSlice = failed.slice(0, maxRows);
    const remainingSlots = Math.max(0, maxRows - failedSlice.length);
    const displayedOps = [...failedSlice, ...inFlight.slice(0, remainingSlots)];

    const kpiValue = !hasSuccess
      ? '-'
      : hasFailures
        ? `${formatOpCount(failedCount, failedOverflow)}${faultsIncomplete && !failedOverflow ? '+' : ''} failed`
        : faultsIncomplete || !runningAvailable
          ? 'Partial'
          : `${formatOpCount(runningCount, runningOverflow)} running`;

    const kpiTone: 'neutral' | 'positive' | 'warning' | 'negative' = !hasSuccess
      ? 'neutral'
      : hasFailures
        ? 'negative'
        : anyDegraded || pendingStates.length > 0 || runningCount > 0 || queuedCount > 0 || runningOverflow || queuedOverflow
          ? 'warning'
          : 'positive';

    const runningLabel = runningAvailable
      ? `${formatOpCount(runningCount, runningOverflow)} running`
      : runningBucket.error
        ? 'running unavailable'
        : 'running loading';
    const queuedLabel = queuedAvailable
      ? `${formatOpCount(queuedCount, queuedOverflow)} queued`
      : queuedBucket.error
        ? 'queued unavailable'
        : 'queued loading';

    const metaIssues: string[] = [];
    if (unavailableStates.length > 0) metaIssues.push(`${unavailableStates.join(', ')} unavailable`);
    if (staleStates.length > 0) metaIssues.push(`${staleStates.join(', ')} stale`);
    if (pendingStates.length > 0) metaIssues.push(`${pendingStates.join(', ')} loading`);

    const kpiMeta = !hasSuccess
      ? (allFailedWithoutSuccess ? (firstError ?? 'Failed to load operations') : 'Loading operations...')
      : metaIssues.length > 0
        ? `Incomplete (${metaIssues.join('; ')}) · ${runningLabel} · ${queuedLabel}`
        : `${runningLabel} · ${queuedLabel}`;

    const viewAllHref =
      failedOnlyCount > 0 && expiredOnlyCount === 0 && expiredAvailable
        ? '/dashboard/operations?state=failed'
        : expiredOnlyCount > 0 && failedOnlyCount === 0 && failedAvailable
          ? '/dashboard/operations?state=expired'
          : '/dashboard/operations';
    const viewAllLabel =
      failedOnlyCount > 0 && expiredOnlyCount === 0 && expiredAvailable
        ? 'View failed'
        : expiredOnlyCount > 0 && failedOnlyCount === 0 && failedAvailable
          ? 'View expired'
          : 'View all';

    return {
      hasSuccess,
      allFailedWithoutSuccess,
      firstError,
      isStale: staleStates.length > 0,
      staleStates,
      unavailableStates,
      pendingStates,
      anyDegraded,
      hasFailures,
      failedCount,
      failedOverflow,
      runningCount,
      runningOverflow,
      queuedCount,
      queuedOverflow,
      displayedOps,
      kpiValue,
      kpiTone,
      kpiMeta,
      viewAllHref,
      viewAllLabel,
    };
  }, [opBuckets]);

  const warmPoolMetrics = useMemo(() => {
    const enabledPools = warmPools.data.filter((pool) => pool.enabled);
    const targetSlots = enabledPools.reduce((sum, pool) => sum + (pool.target_ready_slots ?? 0), 0);
    const readySlots = enabledPools.reduce((sum, pool) => sum + (pool.ready_slots ?? 0), 0);
    const warmingSlots = enabledPools.reduce((sum, pool) => sum + (pool.warming_slots ?? 0), 0);
    const deficitPools = enabledPools
      .map((pool) => ({
        pool,
        deficit: Math.max(0, (pool.target_ready_slots ?? 0) - (pool.ready_slots ?? 0)),
      }))
      .filter((item) => item.deficit > 0)
      .sort((a, b) => b.deficit - a.deficit);

    const enabledPolicies = warmPoolPolicies.data.filter((p) => p.enabled).length;
    const totalDeficit = deficitPools.reduce((sum, item) => sum + item.deficit, 0);

    return {
      enabledPoolsCount: enabledPools.length,
      totalPoolsCount: warmPools.data.length,
      enabledPolicies,
      totalPolicies: warmPoolPolicies.data.length,
      targetSlots,
      readySlots,
      warmingSlots,
      totalDeficit,
      deficitPools: deficitPools.slice(0, 6),
    };
  }, [warmPools.data, warmPoolPolicies.data]);

  const nodeNameById = useMemo(() => {
    const map = new Map<string, string>();
    for (const node of nodes.data) {
      map.set(node.id, node.name?.trim() || node.k8s_node_name?.trim() || node.id.slice(0, 12));
    }
    return map;
  }, [nodes.data]);

  const nodesHasSuccess = nodes.lastSuccessAt !== null;
  const nodesStale = nodes.error !== null && nodesHasSuccess;

  const fleetCountsHasSuccess = fleetCounts.lastSuccessAt !== null && fleetCounts.data !== null;
  const fleetCountsStale = fleetCountsHasSuccess && fleetCounts.error !== null;

  const activeFleetValue = fleetCountsHasSuccess
    ? formatCompactNumber(fleetCounts.data!.running)
    : !fleetCounts.loaded || !nodesHasSuccess
      ? '-'
      : fleetMetrics.occupancyStatus === 'unavailable'
        ? '—'
        : fleetMetrics.occupancyStatus === 'partial'
          ? `${formatCompactNumber(fleetMetrics.activeTotal)} (partial)`
          : formatCompactNumber(fleetMetrics.activeTotal);

  const activeFleetMeta = useMemo(() => {
    if (fleetCountsHasSuccess) {
      const counts = fleetCounts.data!;
      const nodeSuffix = nodesHasSuccess ? ` across ${fleetMetrics.totalNodes} nodes` : '';
      const base = `${formatCompactNumber(counts.listed)} non-deleted sandboxes${nodeSuffix}`;
      return fleetCountsStale ? `Stale · ${fleetCounts.error} (${base})` : base;
    }
    if (!fleetCounts.loaded) return 'Loading fleet load...';
    if (!nodesHasSuccess) return nodes.error ?? 'Loading fleet load...';
    const base =
      fleetMetrics.occupancyStatus === 'unavailable'
        ? `Per-node occupancy on Nodes page (${fleetMetrics.totalNodes} nodes)`
        : fleetMetrics.occupancyStatus === 'partial'
          ? `Subtotal from ${fleetMetrics.occupancyCountedNodes} of ${fleetMetrics.totalNodes} nodes · ${formatCompactNumber(fleetMetrics.localSnapshotsTotal)} local snapshots`
          : `${formatCompactNumber(fleetMetrics.localSnapshotsTotal)} local snapshots across ${fleetMetrics.totalNodes} nodes`;
    return nodesStale ? `Stale · ${nodes.error} (${base})` : base;
  }, [
    fleetCounts.data,
    fleetCounts.error,
    fleetCounts.loaded,
    fleetCountsHasSuccess,
    fleetCountsStale,
    nodes.error,
    nodesHasSuccess,
    nodesStale,
    fleetMetrics,
  ]);

  const fleetNodesTone: 'neutral' | 'positive' | 'warning' | 'negative' = !nodesHasSuccess
    ? 'neutral'
    : fleetMetrics.unreachableCount > 0 || fleetMetrics.errorCount > 0
      ? 'negative'
      : nodesStale || fleetMetrics.drainingCount > 0 || fleetMetrics.staleCount > 0 || fleetMetrics.cordonedCount > 0
        ? 'warning'
        : 'positive';

  const anyFeedError = Boolean(
    attention.error ||
      nodes.error ||
      fleetCounts.error ||
      operationMetrics.anyDegraded ||
      warmPools.error ||
      warmPoolPolicies.error ||
      auditEvents.error,
  );

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 20 }}>
      <PageHeader
        title="Control Tower"
        subtitle="Live cluster health, failing sandboxes, node watchlist, and control-plane operations."
        actions={
          <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
            {updatedAt !== null ? (
              <span style={{ fontSize: 12, color: anyFeedError ? 'var(--warning-fg)' : 'var(--fg-tertiary)' }}>
                Updated {formatRelativeTime(new Date(updatedAt).toISOString(), nowMs)}
                {anyFeedError ? ' · some feeds stale' : ''}
              </span>
            ) : !refreshing && anyFeedError ? (
              <span style={{ fontSize: 12, color: 'var(--negative-fg)' }}>Refresh failed</span>
            ) : null}
            <Button
              icon={<IconRefresh size={14} stroke={1.75} />}
              onClick={() => void loadAll()}
            >
              {refreshing ? 'Refreshing...' : 'Refresh'}
            </Button>
          </div>
        }
      />

      {/* Primary KPI Row */}
      <div className="space-metric-strip">
        <MetricCard
          label="Needs Attention"
          value={attentionMetrics.displayValue}
          meta={attentionMetrics.meta}
          tone={attentionMetrics.tone}
          icon={<IconAlertTriangle size={16} stroke={1.75} />}
          href="/dashboard/sandboxes?status=failed,quarantined"
        />

        <MetricCard
          label="Active Fleet Load"
          value={activeFleetValue}
          meta={activeFleetMeta}
          tone={
            fleetCountsHasSuccess
              ? fleetCountsStale
                ? 'warning'
                : 'neutral'
              : !nodesHasSuccess
                ? 'neutral'
                : nodesStale
                  ? 'warning'
                  : 'neutral'
          }
          icon={<IconBox size={16} stroke={1.75} />}
          href={`/dashboard/sandboxes?node=assigned&status=${ACTIVE_FLEET_STATUSES}`}
        />

        <MetricCard
          label="Fleet Nodes"
          value={nodesHasSuccess ? `${fleetMetrics.readyWorkers} / ${fleetMetrics.workerTotal}` : '-'}
          meta={
            !nodesHasSuccess
              ? (nodes.error ?? 'Loading fleet nodes...')
              : nodesStale
                ? `Stale · ${nodes.error}`
                : fleetMetrics.breakdownText
          }
          tone={fleetNodesTone}
          icon={<IconServer2 size={16} stroke={1.75} />}
          href="/dashboard/nodes"
        />

        <MetricCard
          label="Operations"
          value={operationMetrics.kpiValue}
          meta={operationMetrics.kpiMeta}
          tone={operationMetrics.kpiTone}
          icon={<IconActivity size={16} stroke={1.75} />}
          href={operationMetrics.viewAllHref}
        />
      </div>

      {/* Primary Triage Grid: Needs Attention Sandboxes + Node Watchlist */}
      <div
        style={{
          display: 'grid',
          gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 460px), 1fr))',
          gap: 16,
          alignItems: 'start',
        }}
      >
        <SectionPanel
          title="Needs Attention Sandboxes"
          subtitle={
            attentionMetrics.isSampled
              ? 'Incomplete sample from newest 25 sandboxes (server filtering unavailable).'
              : attentionMetrics.hasMore
                ? `Newest ${Math.min(8, attentionMetrics.count)} of ${attentionMetrics.moreCountLabel} failed & quarantined sandboxes across the cluster.`
                : 'Failed and quarantined sandboxes requiring operator triage.'
          }
          extra={
            <Link
              href="/dashboard/sandboxes?status=failed,quarantined"
              style={{
                display: 'inline-flex',
                alignItems: 'center',
                gap: 4,
                fontSize: 12.5,
                color: 'var(--accent-strong)',
                textDecoration: 'none',
                fontWeight: 500,
              }}
            >
              <span>View all</span>
              <IconArrowUpRight size={14} stroke={1.8} />
            </Link>
          }
          noPadding
        >
          {attention.error && !attentionMetrics.hasSuccess ? (
            <div style={{ padding: 16, color: 'var(--negative-fg)', fontSize: 13 }}>{attention.error}</div>
          ) : !attentionMetrics.hasSuccess ? (
            <div style={{ padding: 16, color: 'var(--fg-tertiary)', fontSize: 13 }}>Loading failed sandboxes...</div>
          ) : (
            <>
              {attentionMetrics.isStale && (
                <div style={{ padding: '10px 14px', color: 'var(--warning-fg)', fontSize: 12, borderBottom: '1px solid var(--border-soft)' }}>
                  Showing stale data — refresh failed: {attention.error}
                </div>
              )}
              {attentionMetrics.topSandboxes.length === 0 ? (
                <div style={{ padding: 20, color: 'var(--fg-secondary)', fontSize: 13 }}>
                  {attentionMetrics.isSampled
                    ? 'No failed or quarantined sandboxes in the newest 25 sampled sandboxes; older failures may exist.'
                    : 'No failed or quarantined sandboxes across the cluster.'}
                </div>
              ) : (() => {
                const hasStoredMismatch = attentionMetrics.topSandboxes.some(
                  (sbx) => attention.data.mode === 'paged' && !isFailedOrQuarantinedSandbox(sbx),
                );
                return (
                <div style={{ overflowX: 'auto' }}>
                  <table
                    className="space-compact-table"
                    style={{
                      width: '100%',
                      minWidth: hasStoredMismatch ? 510 : 440,
                      borderCollapse: 'collapse',
                      tableLayout: 'fixed',
                    }}
                  >
                    <thead>
                      <tr style={{ borderBottom: '1px solid var(--border-soft)', fontSize: 11.5, color: 'var(--fg-tertiary)', textAlign: 'left' }}>
                        <th style={{ padding: '10px 14px', fontWeight: 500 }}>Sandbox &amp; reason</th>
                        <th style={{ padding: '10px 10px', fontWeight: 500, width: hasStoredMismatch ? 188 : 112 }}>State</th>
                        <th style={{ padding: '10px 10px', fontWeight: 500, width: 110 }}>Node</th>
                        <th style={{ padding: '10px 14px', fontWeight: 500, width: 64, textAlign: 'right' }}>Age</th>
                      </tr>
                    </thead>
                    <tbody>
                      {attentionMetrics.topSandboxes.map((sbx) => {
                        const publicId = publicSandboxIdFromAny(sbx.id) ?? sbx.id;
                        const state = sbx.lifecycle || sbx.status || 'failed';
                        const observedDiffersFromStored =
                          attention.data.mode === 'paged' && !isFailedOrQuarantinedSandbox(sbx);
                        const activeNodeId = sbx.active_node_id ?? sbx.active_node?.id ?? null;
                        const nodeLabel = activeNodeId
                          ? (sbx.active_node?.name?.trim() || nodeNameById.get(activeNodeId) || activeNodeId.slice(0, 12))
                          : null;
                        const shortNode = nodeLabel ? nodeLabel.replace(/\.ec2\.internal$/, '') : null;
                        return (
                          <tr key={sbx.id} style={{ borderBottom: '1px solid var(--border-soft)', fontSize: 12.5 }}>
                            <td data-label="Sandbox" style={{ padding: '9px 14px', overflow: 'hidden' }}>
                              <div style={{ display: 'flex', alignItems: 'baseline', gap: 6, minWidth: 0 }}>
                                <Tooltip title={sbx.name ? `${sbx.name} (${publicId})` : publicId}>
                                  <Link
                                    href={`/dashboard/sandboxes/${encodeURIComponent(publicId)}`}
                                    className="space-mono"
                                    style={{
                                      color: 'var(--fg-primary)',
                                      textDecoration: 'none',
                                      fontWeight: 500,
                                      minWidth: 0,
                                      overflow: 'hidden',
                                      textOverflow: 'ellipsis',
                                      whiteSpace: 'nowrap',
                                    }}
                                  >
                                    {sbx.name || publicId}
                                  </Link>
                                </Tooltip>
                                {sbx.name && (
                                  <span className="space-mono" style={{ fontSize: 11, color: 'var(--fg-tertiary)', flexShrink: 0, whiteSpace: 'nowrap' }}>
                                    {publicId.slice(-8)}
                                  </span>
                                )}
                              </div>
                              {sbx.failure_reason && (
                                <Tooltip title={sbx.failure_reason}>
                                  <div
                                    style={{
                                      fontSize: 11.5,
                                      color: 'var(--negative-fg)',
                                      overflow: 'hidden',
                                      textOverflow: 'ellipsis',
                                      whiteSpace: 'nowrap',
                                      marginTop: 2,
                                    }}
                                  >
                                    {sbx.failure_reason}
                                  </div>
                                </Tooltip>
                              )}
                            </td>
                            <td data-label="State" style={{ padding: '9px 10px', overflow: 'hidden', whiteSpace: 'nowrap' }}>
                              {observedDiffersFromStored ? (
                                <Tooltip title={`Stored lifecycle is failed or quarantined; node observation reports "${state}".`}>
                                  <div style={{ display: 'flex', flexDirection: 'column', gap: 2, alignItems: 'flex-start', maxWidth: '100%' }}>
                                    <StatusPill tone="warning">stored failed/quarantined</StatusPill>
                                    <span
                                      style={{
                                        fontSize: 11,
                                        color: 'var(--fg-tertiary)',
                                        maxWidth: '100%',
                                        overflow: 'hidden',
                                        textOverflow: 'ellipsis',
                                        whiteSpace: 'nowrap',
                                      }}
                                    >
                                      node observed: {state}
                                    </span>
                                  </div>
                                </Tooltip>
                              ) : (
                                <StatusPill tone={sandboxStateTone(state)}>{state}</StatusPill>
                              )}
                            </td>
                            <td data-label="Node" style={{ padding: '9px 10px', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                              {activeNodeId ? (
                                <Tooltip title={nodeLabel ?? activeNodeId}>
                                  <Link
                                    href={`/dashboard/nodes/${encodeURIComponent(activeNodeId)}`}
                                    className="space-mono"
                                    style={{ color: 'var(--fg-secondary)', textDecoration: 'none', fontSize: 12 }}
                                  >
                                    {shortNode}
                                  </Link>
                                </Tooltip>
                              ) : (
                                <span style={{ color: 'var(--fg-tertiary)' }}>unassigned</span>
                              )}
                            </td>
                            <td data-label="Age" style={{ padding: '9px 14px', textAlign: 'right', whiteSpace: 'nowrap', color: 'var(--fg-tertiary)', fontSize: 12 }}>
                              {formatRelativeTime(sbx.updated_at || sbx.created_at, nowMs)}
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
                );
              })()}
            </>
          )}
        </SectionPanel>

        <SectionPanel
          title="Node Watchlist"
          subtitle={
            !nodesHasSuccess
              ? 'Loading fleet nodes...'
              : fleetMetrics.degradedCount > 0
                ? `${fleetMetrics.degradedCount} node${fleetMetrics.degradedCount === 1 ? '' : 's'} degraded, draining, stale, or cordoned.`
                : fleetMetrics.occupancyStatus === 'unavailable'
                  ? 'All nodes healthy; showing sample worker nodes.'
                  : 'All nodes healthy; showing highest-occupancy workers.'
          }
          extra={
            <Link
              href="/dashboard/nodes"
              style={{
                display: 'inline-flex',
                alignItems: 'center',
                gap: 4,
                fontSize: 12.5,
                color: 'var(--accent-strong)',
                textDecoration: 'none',
                fontWeight: 500,
              }}
            >
              <span>All nodes</span>
              <IconArrowUpRight size={14} stroke={1.8} />
            </Link>
          }
          noPadding
        >
          {nodes.error && !nodesHasSuccess ? (
            <div style={{ padding: 16, color: 'var(--negative-fg)', fontSize: 13 }}>{nodes.error}</div>
          ) : !nodesHasSuccess ? (
            <div style={{ padding: 16, color: 'var(--fg-tertiary)', fontSize: 13 }}>Loading fleet nodes...</div>
          ) : (
            <>
              {nodesStale && (
                <div style={{ padding: '10px 14px', color: 'var(--warning-fg)', fontSize: 12, borderBottom: '1px solid var(--border-soft)' }}>
                  Showing stale data — refresh failed: {nodes.error}
                </div>
              )}
              {fleetMetrics.displayedNodes.length === 0 ? (
                <div style={{ padding: 20, color: 'var(--fg-secondary)', fontSize: 13 }}>No nodes registered in this cluster.</div>
              ) : (
                <div style={{ overflowX: 'auto' }}>
                  <table className="space-compact-table" style={{ width: '100%', borderCollapse: 'collapse' }}>
                    <thead>
                      <tr style={{ borderBottom: '1px solid var(--border-soft)', fontSize: 11.5, color: 'var(--fg-tertiary)', textAlign: 'left' }}>
                        <th style={{ padding: '10px 14px', fontWeight: 500 }}>Node</th>
                        <th style={{ padding: '10px 10px', fontWeight: 500 }}>Health</th>
                        <th style={{ padding: '10px 10px', fontWeight: 500, textAlign: 'right' }}>Active</th>
                        <th style={{ padding: '10px 10px', fontWeight: 500, textAlign: 'right' }}>Snapshots</th>
                        <th style={{ padding: '10px 14px', fontWeight: 500, textAlign: 'right' }}>Seen</th>
                      </tr>
                    </thead>
                    <tbody>
                      {fleetMetrics.displayedNodes.map(({ node, health }) => {
                        const displayName = node.name?.trim() || node.k8s_node_name?.trim() || node.id.slice(0, 12);
                        const quarantinedSlots = node.network_slots?.quarantined ?? 0;
                        return (
                          <tr key={node.id} style={{ borderBottom: '1px solid var(--border-soft)', fontSize: 12.5 }}>
                            <td data-label="Node" style={{ padding: '9px 14px', whiteSpace: 'nowrap' }}>
                              <Link
                                href={`/dashboard/nodes/${encodeURIComponent(node.id)}`}
                                className="space-mono"
                                style={{ color: 'var(--fg-primary)', textDecoration: 'none', fontWeight: 500 }}
                              >
                                {displayName}
                              </Link>
                              <div style={{ fontSize: 11, color: 'var(--fg-tertiary)' }}>
                                {node.role || 'worker'}
                                {node.node_group_id ? ` · ${node.node_group_id}` : ''}
                              </div>
                            </td>
                            <td data-label="Health" style={{ padding: '9px 10px', whiteSpace: 'nowrap' }}>
                              <StatusPill tone={health.tone}>{health.label}</StatusPill>
                              {quarantinedSlots > 0 && health.category !== 'quarantined' && (
                                <span style={{ marginLeft: 6, fontSize: 11, color: 'var(--negative-fg)' }}>
                                  {quarantinedSlots} quarantined
                                </span>
                              )}
                            </td>
                            <td data-label="Active" style={{ padding: '9px 10px', textAlign: 'right', whiteSpace: 'nowrap', fontVariantNumeric: 'tabular-nums' }}>
                              {(() => {
                                const rowOcc = watchlistOccupancy[node.id];
                                const active = rowOcc?.counted?.sandboxes_active ?? (node.occupancy_unavailable ? null : node.sandboxes_active);
                                const stale = Boolean(rowOcc?.unavailable && rowOcc.counted);
                                if (active === null || active === undefined) {
                                  return <span style={{ color: 'var(--fg-tertiary)' }}>-</span>;
                                }
                                if (stale) {
                                  return (
                                    <Tooltip title="Last occupancy read failed; showing previous count">
                                      <span style={{ color: 'var(--warning-fg)' }}>{active} (stale)</span>
                                    </Tooltip>
                                  );
                                }
                                return active;
                              })()}
                            </td>
                            <td data-label="Snapshots" style={{ padding: '9px 10px', textAlign: 'right', whiteSpace: 'nowrap', fontVariantNumeric: 'tabular-nums', color: 'var(--fg-secondary)' }}>
                              {(() => {
                                const rowOcc = watchlistOccupancy[node.id];
                                const snaps = rowOcc?.counted?.sandboxes_local_snapshots ?? (node.occupancy_unavailable ? null : node.sandboxes_local_snapshots);
                                const stale = Boolean(rowOcc?.unavailable && rowOcc.counted);
                                if (snaps === null || snaps === undefined) return '-';
                                if (stale) {
                                  return (
                                    <Tooltip title="Last occupancy read failed; showing previous count">
                                      <span style={{ color: 'var(--warning-fg)' }}>{snaps} (stale)</span>
                                    </Tooltip>
                                  );
                                }
                                return snaps;
                              })()}
                            </td>
                            <td data-label="Seen" style={{ padding: '9px 14px', textAlign: 'right', whiteSpace: 'nowrap', color: 'var(--fg-tertiary)', fontSize: 12 }}>
                              {(node.role ?? '').toLowerCase() === 'cluster'
                                ? '-'
                                : formatRelativeTime(node.status?.observed_at || node.last_heartbeat, nowMs)}
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              )}
            </>
          )}
        </SectionPanel>
      </div>

      {/* Operations & Warm Pools Row */}
      <div className="space-split-grid">
        <SectionPanel
          title="Failed & In-Flight Operations"
          subtitle="Failed and expired operations are pinned first ahead of running and queued work, newest created first."
          extra={
            <Link
              href={operationMetrics.viewAllHref}
              style={{
                display: 'inline-flex',
                alignItems: 'center',
                gap: 4,
                fontSize: 12.5,
                color: 'var(--accent-strong)',
                textDecoration: 'none',
                fontWeight: 500,
              }}
            >
              <span>{operationMetrics.viewAllLabel}</span>
              <IconArrowUpRight size={14} stroke={1.8} />
            </Link>
          }
          noPadding
        >
          {operationMetrics.allFailedWithoutSuccess ? (
            <div style={{ padding: 16, color: 'var(--negative-fg)', fontSize: 13 }}>
              {operationMetrics.firstError ?? 'Failed to load operations'}
            </div>
          ) : !operationMetrics.hasSuccess ? (
            <div style={{ padding: 16, color: 'var(--fg-tertiary)', fontSize: 13 }}>Loading operations...</div>
          ) : (
            <>
              {operationMetrics.staleStates.length > 0 || operationMetrics.unavailableStates.length > 0 ? (
                <div style={{ padding: '10px 14px', color: 'var(--warning-fg)', fontSize: 12, borderBottom: '1px solid var(--border-soft)' }}>
                  {[
                    operationMetrics.staleStates.length > 0
                      ? `Showing retained stale data for: ${operationMetrics.staleStates.join(', ')}`
                      : null,
                    operationMetrics.unavailableStates.length > 0
                      ? `Unavailable states: ${operationMetrics.unavailableStates.join(', ')}`
                      : null,
                  ]
                    .filter(Boolean)
                    .join(' · ')}. Click Refresh to retry.
                </div>
              ) : operationMetrics.pendingStates.length > 0 ? (
                <div style={{ padding: '10px 14px', color: 'var(--fg-tertiary)', fontSize: 12, borderBottom: '1px solid var(--border-soft)' }}>
                  Loading remaining operation states ({operationMetrics.pendingStates.join(', ')})...
                </div>
              ) : null}
              {operationMetrics.displayedOps.length === 0 ? (
                <div style={{ padding: 20, color: 'var(--fg-secondary)', fontSize: 13 }}>
                  {operationMetrics.unavailableStates.length > 0
                    ? `No operations in loaded states; ${operationMetrics.unavailableStates.join(', ')} could not be loaded.`
                    : operationMetrics.pendingStates.length > 0
                      ? `No operations in loaded states yet; still loading ${operationMetrics.pendingStates.join(', ')}.`
                      : 'No failed, expired, running, or queued operations.'}
                </div>
              ) : (
                <div style={{ overflowX: 'auto' }}>
                  <table className="space-compact-table" style={{ width: '100%', borderCollapse: 'collapse' }}>
                    <thead>
                      <tr style={{ borderBottom: '1px solid var(--border-soft)', fontSize: 11.5, color: 'var(--fg-tertiary)', textAlign: 'left' }}>
                        <th style={{ padding: '10px 14px', fontWeight: 500 }}>Kind</th>
                        <th style={{ padding: '10px 10px', fontWeight: 500 }}>State</th>
                        <th style={{ padding: '10px 10px', fontWeight: 500 }}>Target</th>
                        <th style={{ padding: '10px 10px', fontWeight: 500 }}>Detail</th>
                        <th style={{ padding: '10px 14px', fontWeight: 500, textAlign: 'right' }}>Created</th>
                      </tr>
                    </thead>
                    <tbody>
                      {operationMetrics.displayedOps.map((op) => {
                        const { tone, icon } = operationToneAndIcon(op.state);
                        const target = formatOperationTarget(op);
                        const detail = extractOperationDetail(op);
                        return (
                          <tr key={op.id} style={{ borderBottom: '1px solid var(--border-soft)', fontSize: 12.5 }}>
                            <td data-label="Kind" style={{ padding: '9px 14px', whiteSpace: 'nowrap' }}>
                              <Link
                                href={`/dashboard/operations?op=${encodeURIComponent(op.id)}`}
                                style={{ color: 'var(--fg-primary)', textDecoration: 'none', fontWeight: 500 }}
                              >
                                {op.kind}
                              </Link>
                            </td>
                            <td data-label="State" style={{ padding: '9px 10px', whiteSpace: 'nowrap' }}>
                              <StatusPill tone={tone} icon={icon}>
                                {op.state}
                              </StatusPill>
                            </td>
                            <td data-label="Target" style={{ padding: '9px 10px', whiteSpace: 'nowrap' }}>
                              {target.href ? (
                                <Link
                                  href={target.href}
                                  className="space-mono"
                                  style={{ color: 'var(--fg-secondary)', textDecoration: 'none', fontSize: 12 }}
                                >
                                  {target.label}
                                </Link>
                              ) : (
                                <span className="space-mono" style={{ color: 'var(--fg-tertiary)', fontSize: 12 }}>
                                  {target.label}
                                </span>
                              )}
                            </td>
                            <td data-label="Detail" style={{ padding: '9px 10px', maxWidth: 260 }}>
                              <Tooltip title={detail !== '-' ? detail : undefined}>
                                <span
                                  style={{
                                    display: 'block',
                                    overflow: 'hidden',
                                    textOverflow: 'ellipsis',
                                    whiteSpace: 'nowrap',
                                    color: op.state === 'failed' || op.state === 'expired' ? 'var(--negative-fg)' : 'var(--fg-secondary)',
                                    fontSize: 12,
                                  }}
                                >
                                  {detail}
                                </span>
                              </Tooltip>
                            </td>
                            <td data-label="Created" style={{ padding: '9px 14px', textAlign: 'right', whiteSpace: 'nowrap', color: 'var(--fg-tertiary)', fontSize: 12 }}>
                              {formatRelativeTime(op.created_at, nowMs)}
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              )}
            </>
          )}
        </SectionPanel>

        <SectionPanel
          title="Warm Pools"
          subtitle={
            warmPools.lastSuccessAt !== null
              ? `${warmPools.error ? 'Stale · ' : ''}${warmPoolMetrics.readySlots} / ${warmPoolMetrics.targetSlots} ready slots across ${warmPoolMetrics.enabledPoolsCount} active pool${warmPoolMetrics.enabledPoolsCount === 1 ? '' : 's'} (${
                  !warmPoolPolicies.loaded
                    ? 'policies loading'
                    : warmPoolPolicies.lastSuccessAt === null
                      ? 'policies unavailable'
                      : `${warmPoolPolicies.error ? 'stale · ' : ''}${warmPoolMetrics.enabledPolicies} ${warmPoolMetrics.enabledPolicies === 1 ? 'policy' : 'policies'}`
                }).`
              : warmPools.error
                ? 'Warm pool data unavailable.'
                : 'Pre-warmed slot inventory and deficits.'
          }
          extra={
            <Link
              href="/dashboard/templates?tab=policies"
              style={{
                display: 'inline-flex',
                alignItems: 'center',
                gap: 4,
                fontSize: 12.5,
                color: 'var(--accent-strong)',
                textDecoration: 'none',
                fontWeight: 500,
              }}
            >
              <span>Manage</span>
              <IconArrowUpRight size={14} stroke={1.8} />
            </Link>
          }
        >
          {warmPoolPolicies.error && (
            <div style={{ color: 'var(--negative-fg)', fontSize: 12.5, marginBottom: 10 }}>
              {warmPoolPolicies.error}
            </div>
          )}
          {warmPools.error && warmPools.lastSuccessAt === null ? (
            <div style={{ color: 'var(--negative-fg)', fontSize: 13 }}>{warmPools.error}</div>
          ) : warmPools.lastSuccessAt === null ? (
            <div style={{ color: 'var(--fg-tertiary)', fontSize: 13 }}>Loading warm pools...</div>
          ) : (
            <>
              {warmPools.error && (
                <div style={{ color: 'var(--warning-fg)', fontSize: 12, marginBottom: 10 }}>
                  Showing stale warm pools — refresh failed: {warmPools.error}
                </div>
              )}
              {warmPoolMetrics.enabledPoolsCount === 0 ? (
                <div style={{ color: 'var(--fg-secondary)', fontSize: 13 }}>
                  No enabled warm pools configured (
                  {!warmPoolPolicies.loaded
                    ? 'policies loading'
                    : warmPoolPolicies.lastSuccessAt === null
                      ? 'policies unavailable'
                      : `${warmPoolMetrics.totalPolicies} ${warmPoolMetrics.totalPolicies === 1 ? 'policy' : 'policies'} defined`}
                  ).
                </div>
              ) : (
                <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
                  <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 10 }}>
                    <StatusPill
                      tone={warmPoolMetrics.totalDeficit > 0 ? 'warning' : 'positive'}
                      icon={<IconFlame size={12} stroke={1.9} />}
                    >
                      {warmPoolMetrics.totalDeficit > 0
                        ? `${warmPoolMetrics.totalDeficit} slot deficit`
                        : 'All targets met'}
                    </StatusPill>
                    <span style={{ fontSize: 12, color: 'var(--fg-tertiary)' }}>
                      {warmPoolMetrics.warmingSlots} warming
                    </span>
                  </div>

                  {warmPoolMetrics.deficitPools.length > 0 ? (
                    <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
                      {warmPoolMetrics.deficitPools.map(({ pool, deficit }) => (
                        <div
                          key={pool.id}
                          style={{
                            display: 'flex',
                            alignItems: 'center',
                            justifyContent: 'space-between',
                            gap: 8,
                            padding: '8px 10px',
                            borderRadius: 'var(--radius-sm)',
                            background: 'var(--bg-subtle)',
                            fontSize: 12.5,
                          }}
                        >
                          <div style={{ minWidth: 0 }}>
                            <div
                              style={{
                                fontWeight: 500,
                                color: 'var(--fg-primary)',
                                overflow: 'hidden',
                                textOverflow: 'ellipsis',
                                whiteSpace: 'nowrap',
                              }}
                            >
                              {pool.template_name}
                            </div>
                            <div style={{ fontSize: 11.5, color: 'var(--fg-tertiary)' }}>
                              {pool.vcpu} vCPU · {pool.memory_mib} MiB · {pool.warming_slots} warming
                            </div>
                          </div>
                          <div style={{ textAlign: 'right', whiteSpace: 'nowrap', fontVariantNumeric: 'tabular-nums' }}>
                            <div style={{ fontWeight: 600, color: 'var(--warning-fg)' }}>
                              {pool.ready_slots} / {pool.target_ready_slots}
                            </div>
                            <div style={{ fontSize: 11, color: 'var(--fg-tertiary)' }}>-{deficit} ready</div>
                          </div>
                        </div>
                      ))}
                    </div>
                  ) : (
                    <div style={{ fontSize: 12.5, color: 'var(--fg-secondary)' }}>
                      All {warmPoolMetrics.enabledPoolsCount} active warm pools are at target ready capacity.
                    </div>
                  )}
                </div>
              )}
            </>
          )}
        </SectionPanel>
      </div>

      {/* Control-Plane Changes Strip */}
      <SectionPanel
        title="Control-Plane Changes"
        subtitle="Latest 8 administrative API mutations and access events."
        extra={
          <Link
            href="/dashboard/audit"
            style={{
              display: 'inline-flex',
              alignItems: 'center',
              gap: 4,
              fontSize: 12.5,
              color: 'var(--accent-strong)',
              textDecoration: 'none',
              fontWeight: 500,
            }}
          >
            <IconShieldLock size={13} stroke={1.8} />
            <span>Audit log</span>
            <IconArrowUpRight size={14} stroke={1.8} />
          </Link>
        }
        noPadding
      >
        {auditEvents.error && auditEvents.lastSuccessAt === null ? (
          <div style={{ padding: 16, color: 'var(--negative-fg)', fontSize: 13 }}>{auditEvents.error}</div>
        ) : auditEvents.lastSuccessAt === null ? (
          <div style={{ padding: 16, color: 'var(--fg-tertiary)', fontSize: 13 }}>Loading audit events...</div>
        ) : (
          <>
            {auditEvents.error && (
              <div style={{ padding: '10px 14px', color: 'var(--warning-fg)', fontSize: 12, borderBottom: '1px solid var(--border-soft)' }}>
                Showing stale audit events — refresh failed: {auditEvents.error}
              </div>
            )}
            {auditEvents.data.length === 0 ? (
              <div style={{ padding: 16, color: 'var(--fg-secondary)', fontSize: 13 }}>No recent control-plane audit events.</div>
            ) : (
              <div style={{ overflowX: 'auto' }}>
                <table className="space-compact-table" style={{ width: '100%', borderCollapse: 'collapse' }}>
                  <thead>
                    <tr style={{ borderBottom: '1px solid var(--border-soft)', fontSize: 11.5, color: 'var(--fg-tertiary)', textAlign: 'left' }}>
                      <th style={{ padding: '9px 14px', fontWeight: 500 }}>Method</th>
                      <th style={{ padding: '9px 10px', fontWeight: 500 }}>Endpoint</th>
                      <th style={{ padding: '9px 10px', fontWeight: 500 }}>Actor</th>
                      <th style={{ padding: '9px 10px', fontWeight: 500 }}>Status</th>
                      <th style={{ padding: '9px 14px', fontWeight: 500, textAlign: 'right' }}>When</th>
                    </tr>
                  </thead>
                  <tbody>
                    {auditEvents.data.map((ev) => (
                      <tr key={ev.id} style={{ borderBottom: '1px solid var(--border-soft)', fontSize: 12.5 }}>
                        <td data-label="Method" style={{ padding: '8px 14px', whiteSpace: 'nowrap' }}>
                          <StatusPill tone={auditMethodTone(ev.method)}>{ev.method}</StatusPill>
                        </td>
                        <td data-label="Endpoint" style={{ padding: '8px 10px', maxWidth: 360 }}>
                          <Tooltip title={ev.path}>
                            <span
                              className="space-mono"
                              style={{
                                display: 'block',
                                overflow: 'hidden',
                                textOverflow: 'ellipsis',
                                whiteSpace: 'nowrap',
                                color: 'var(--fg-primary)',
                                fontSize: 12,
                              }}
                            >
                              {ev.path}
                            </span>
                          </Tooltip>
                        </td>
                        <td data-label="Actor" style={{ padding: '8px 10px', whiteSpace: 'nowrap', color: 'var(--fg-secondary)', fontSize: 12 }}>
                          {ev.actor_email || ev.actor_user_id || '-'}
                        </td>
                        <td data-label="Status" style={{ padding: '8px 10px', whiteSpace: 'nowrap' }}>
                          <StatusPill tone={ev.success ? 'positive' : 'negative'}>{ev.status_code}</StatusPill>
                        </td>
                        <td data-label="When" style={{ padding: '8px 14px', textAlign: 'right', whiteSpace: 'nowrap', color: 'var(--fg-tertiary)', fontSize: 12 }}>
                          {formatRelativeTime(ev.created_at, nowMs)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </>
        )}
      </SectionPanel>
    </div>
  );
}

import { ConfirmAction } from '@/components/confirm-action';
import { type ReactNode, useEffect, useMemo, useRef, useState } from 'react';
import { Link } from 'wouter';
import styles from './nodes.module.css';
import { adminApi } from '@/lib/api';
import { nodeActions, type NodeAction } from '@/lib/node-actions';
import {
  confirmationPhrase,
  DrainCandidatesPollPacer,
  fetchBoundedDrainCandidates,
  formatDuration,
  heartbeat as nodeHeartbeat,
  liveness as nodeLiveness,
  NodesReadTracker,
  STALE_CRITICAL_MS,
  STALE_SERIOUS_MS,
  terminateRefusal,
  verifyDrainBeforeConfirm,
  type StaleLevel,
} from '@/lib/node-drain';
import { isNodeSortKey, sortNodes, type NodeSortFacts, type NodeSortKey, type NodeSortOrder } from '@/lib/node-sort';
import { TypedConfirmModal } from '@/components/typed-confirm-modal';
import { shownName } from '@/lib/node-filter';
import { DrainPreviewAll, DrainPreviewPanel, ReadinessBadge } from '@/components/drain-preview';
import { MetricCard, PageHeader, SectionPanel, StatusPill, stackColumns, type SemanticTone } from '@/components/ui-primitives';
import {
  DRAIN_CHANGED,
  compactDrainCell,
  closesOnDrainChange,
  drainSeen,
  isV2Drain,
  isV2DrainBody,
  readDrain,
  unknownEngine,
  v2DrainRefusal,
  v2HoldRefusal,
} from '@/lib/drain-progress';
import {
  DRAIN_PREVIEW_TIMEOUT_MS,
  PREVIEW_ALL_CONCURRENCY,
  PREVIEW_TOOLTIP,
  previewPath,
  previewRow,
  runBounded,
  type DrainPreview,
  type PreviewRow,
} from '@/lib/drain-preview';
import {
  OCCUPANCY_READ_TIMEOUT_MS,
  fillOccupancy,
  occupancyFills,
  occupancyPath,
  pageOccupancyTargets,
  settleOccupancy,
  type RowOccupancy,
} from '@/lib/node-occupancy';
import { withTimeout } from '@/lib/serial-reads';
import { useAuth } from '@/lib/auth';
import { publicSandboxIdFromAny, sandboxLabelOrId } from '@/lib/sandbox-id';
import {
  AdminNodeResponse,
  DrainMode,
  NodeRole,
  NodeView,
  ReconciliationStatus,
} from '@/lib/types';
import { nextTablePage, tablePagination } from '@/lib/table-pagination';
import {
  markViewRefreshed,
  runLockedViewRefresh,
  VIEW_REFRESH_INTERVAL_MS,
  VIEW_REFRESH_STALE_MS,
} from '@/lib/view-refresh';
import {
  Alert,
  App,
  Button,
  Checkbox,
  Drawer,
  Form,
  Input,
  Modal,
  Pagination,
  Select,
  Space,
  Table,
  Tooltip,
  Typography,
} from 'antd';
import {
  IconActivityHeartbeat,
  IconAlertTriangle,
  IconBolt,
  IconCircleCheck,
  IconEye,
  IconLoader2,
  IconPlayerPause,
  IconPlayerPlay,
  IconPlus,
  IconPower,
  IconRefresh,
  IconSearch,
  IconServer,
  IconTrash,
} from '@tabler/icons-react';
import { runtimeInstallationLines } from '@/lib/node-state';
import type { ColumnsType } from 'antd/es/table';
import type { SorterResult } from 'antd/es/table/interface';

const { Text } = Typography;

const roleOptions = [
  { label: 'Worker', value: 'worker' },
  { label: 'Builder', value: 'builder' },
  { label: 'Cluster', value: 'cluster' },
];

type NodeTriageTab = 'all' | 'ready' | 'draining' | 'stale' | 'drain_candidates';

interface AdminNodeDrainability {
  live_residents: number;
  live_long_runners: number;
  long_runner_age_hours: number;
  local_snapshots: number;
  heartbeat_fresh: boolean;
  drain_blockers: number;
  terminate_blockers: number;
}

type AdminNodeWithDrainability = AdminNodeResponse & {
  drainability?: AdminNodeDrainability | null;
};

type NodeRow = NodeView & {
  drainability?: AdminNodeDrainability | null;
};

const DRAINABILITY_LONG_RUNNER_HOURS = 24;

interface NodeSandboxPage {
  sandboxes: { id: string; lifecycle: string; active_node_id: string | null; target_node_id: string | null }[];
  next_after: string | null;
}

const NODE_STATUS_REFRESH_KEY_PREFIX = 'dashboard:nodes:status';
const OCCUPANCY_REFRESH_MS = 30_000;
const NODES_PAGE_SIZE = 25;
const RECONCILER_STALE_GRACE_SECS = 30;
const REFRESH_CLICK_COOLDOWN_MS = 3000;

function roleTone(role: NodeRole): SemanticTone {
  switch (role) {
    case 'worker':
      return 'info';
    case 'builder':
      return 'positive';
    case 'cluster':
      return 'warning';
    default:
      return 'neutral';
  }
}

function managedByTone(managedBy: string): SemanticTone {
  switch (managedBy) {
    case 'space':
      return 'info';
    case 'k8s':
    default:
      return 'neutral';
  }
}

function drainPhaseTone(phase: string): SemanticTone {
  switch (phase) {
    case 'draining':
      return 'warning';
    case 'drained':
      return 'info';
    case 'terminating':
      return 'negative';
    default:
      return 'neutral';
  }
}

function formatUnixAge(unixSecs: number, nowMs = Date.now()) {
  if (!unixSecs) {
    return 'never';
  }
  const seconds = Math.max(0, Math.floor(nowMs / 1000) - unixSecs);
  if (seconds < 60) {
    return `${seconds}s ago`;
  }
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) {
    return `${minutes}m ago`;
  }
  const hours = Math.floor(minutes / 60);
  if (hours < 24) {
    return `${hours}h ago`;
  }
  return `${Math.floor(hours / 24)}d ago`;
}

function formatIsoAge(value: string | null | undefined, nowMs = Date.now()) {
  if (!value) {
    return 'never';
  }
  return formatUnixAge(Math.floor(new Date(value).getTime() / 1000), nowMs);
}

function formatUnixTime(unixSecs: number) {
  return unixSecs ? new Date(unixSecs * 1000).toLocaleString() : 'never';
}

function isReconciliationStale(status: ReconciliationStatus, nowMs = Date.now()) {
  const lastAt = status.last_success_at_unix_secs || status.last_completed_at_unix_secs;
  if (status.running) {
    return false;
  }
  if (!lastAt) {
    return true;
  }
  const graceSecs = Math.max(status.poll_interval_secs * 3, RECONCILER_STALE_GRACE_SECS);
  return Math.floor(nowMs / 1000) - lastAt > graceSecs;
}

function formatReasonLabel(reason: string) {
  return reason
    .split('_')
    .filter(Boolean)
    .join(' ');
}

function triggerReasons(node: NodeView) {
  return node.reconcile_trigger?.reasons ?? [];
}

// Not live, as the Liveness column reads it: stale, unreachable or never
// reported (see `liveness` in `lib/node-drain.ts`).
function isNodeHeartbeatStale(node: NodeView, nowMs: number) {
  return nodeLiveness(node, nowMs).state !== 'live';
}

function isNodeDrainingOrCordoned(node: NodeView) {
  return Boolean(node.drain_phase || node.cordoned);
}

function isNodeStale(node: NodeView, nowMs: number) {
  return node.role !== 'cluster' && isNodeHeartbeatStale(node, nowMs);
}

function isNodeReady(node: NodeView, nowMs: number) {
  return !isNodeDrainingOrCordoned(node) && !isNodeStale(node, nowMs);
}

function reconcileUnavailableReason(node: NodeView) {
  if (node.role !== 'worker' && node.role !== 'builder') {
    return 'Only worker and builder nodes support reconciliation';
  }
  if (!node.status?.health) {
    return 'Reconciler status is not loaded';
  }
  if (!node.status.health.reachable) {
    return node.status.health.error || 'node-api is not reachable';
  }
  if (!node.status.health.node_ctl) {
    return 'node-ctl status is not available';
  }
  if (!node.status.health.node_ctl.reachable) {
    return node.status.health.node_ctl.error || 'node-ctl is not reachable';
  }
  return null;
}

function observedAtMs(node: NodeView) {
  return node.status?.observed_at ? new Date(node.status.observed_at).getTime() : 0;
}

function mergeNodesMonotonic<T extends NodeView>(previous: T[], next: T[]): T[] {
  const previousById = new Map(previous.map((node) => [node.id, node]));
  return next.map((node) => {
    const previousNode = previousById.get(node.id);
    if (previousNode?.status && !node.status) {
      return { ...node, status: previousNode.status };
    }
    if (!previousNode?.status || !node.status) {
      return node;
    }
    return observedAtMs(previousNode) > observedAtMs(node)
      ? { ...node, status: previousNode.status }
      : node;
  });
}

function renderDrainability(node: NodeRow) {
  const d = node.drainability;
  if (!d) {
    return <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>Server did not return score</Text>;
  }
  const drainBlockers = typeof d.drain_blockers === 'number' ? d.drain_blockers : 0;
  const terminateBlockers = typeof d.terminate_blockers === 'number' ? d.terminate_blockers : 0;
  const hasBlockers = drainBlockers > 0;
  const tone: SemanticTone = !d.heartbeat_fresh
    ? 'negative'
    : hasBlockers
      ? 'warning'
      : d.live_residents === 0 && d.local_snapshots === 0
        ? 'positive'
        : 'info';
  const badgeText = !d.heartbeat_fresh
    ? 'stale heartbeat'
    : hasBlockers
      ? `${drainBlockers} blocker${drainBlockers === 1 ? '' : 's'}`
      : d.live_residents === 0
        ? 'clear to drain'
        : 'drainable';
  const tooltipLines = [
    `live residents: ${d.live_residents}`,
    `long runners (>=${d.long_runner_age_hours}h): ${d.live_long_runners}`,
    `local snapshots: ${d.local_snapshots}`,
    `heartbeat fresh: ${d.heartbeat_fresh ? 'yes' : 'no'}`,
    drainBlockers > 0 ? `drain blockers: ${drainBlockers}` : 'drain blockers: none',
    terminateBlockers > 0 ? `terminate blockers: ${terminateBlockers}` : 'terminate blockers: none',
  ].join('\n');

  return (
    <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{tooltipLines}</span>}>
      <Space orientation="vertical" size={2} style={{ minWidth: 0 }}>
        <StatusPill tone={tone}>{badgeText}</StatusPill>
        <Text type="secondary" className="space-tabular" style={{ fontSize: 'var(--type-caption)' }}>
          {d.live_residents} live · {d.live_long_runners} &gt;{d.long_runner_age_hours}h · {d.local_snapshots} snaps
        </Text>
      </Space>
    </Tooltip>
  );
}

// A stale or unreachable node's pill tone by how long the node has been silent.
const STALE_TONE: Record<StaleLevel, SemanticTone> = {
  minor: 'warning',
  serious: 'warning',
  critical: 'negative',
};

function renderNodeLiveness(node: NodeView, nowMs: number) {
  if (node.role === 'cluster') {
    return <Text type="secondary">-</Text>;
  }
  const beat = nodeHeartbeat(node, nowMs);
  const live = nodeLiveness(node, nowMs);
  const scheduling = node.status?.scheduling;
  const reachable = node.status?.reachable ?? false;
  const notDead = 'The machine may be gone, or its node-api may be wedged or unable to reach the control plane.';
  const tooltip = [
    live.state === 'live'
      ? 'live: the node answered its last status observation, and it is still fresh'
      : live.state === 'unreachable'
        ? `unreachable: the last status observation, ${formatDuration(live.atLeastMs)} ago, did not reach the node; it may have stopped answering earlier. ${notDead}`
        : live.state === 'stale'
          ? `stale: nothing heard for ${formatDuration(live.silentMs)}, since the last ${node.status ? 'status observation that answered' : 'heartbeat'}. ${notDead}`
          : 'never reported: the control plane has no status snapshot or heartbeat from this node',
    live.state === 'live'
      ? `last observation: ${new Date(live.observedAtMs).toLocaleString()}`
      : live.state === 'unreachable'
        ? `failed observation: ${new Date(live.sinceMs).toLocaleString()}`
        : live.state === 'stale'
          ? `${node.status ? 'last answered' : 'last heartbeat'}: ${new Date(live.heardAtMs).toLocaleString()}`
          : null,
    node.status
      ? `stale after: ${new Date(node.status.stale_after).toLocaleString()}${beat.windowMs !== null ? ` (the node's ${formatDuration(beat.windowMs)} window)` : ''}`
      : 'no status snapshot received',
    node.status ? `node-api: ${reachable ? 'reachable' : 'unreachable'}` : 'node-api: not loaded',
    node.status?.error,
    scheduling ? `scheduling: ${scheduling.status}` : 'scheduling: unknown',
    scheduling?.reason,
    `ready slots: ${scheduling?.network_slots_ready ?? '-'}`,
    `leased slots: ${scheduling?.network_slots_leased ?? '-'}`,
    `max slots: ${scheduling?.network_pool_max_slots ?? '-'}`,
    `stale and unreachable warn immediately, escalate after ${STALE_SERIOUS_MS / 60_000} minutes, and turn critical after ${STALE_CRITICAL_MS / 3_600_000} hour`,
  ]
    .filter(Boolean)
    .join('\n');

  const pill = live.state === 'live'
    ? (
      <StatusPill tone="positive">
        <span className="space-tabular">live · {formatDuration(Math.max(0, nowMs - live.observedAtMs))} ago</span>
      </StatusPill>
    )
    : live.state === 'unreachable'
      ? (
        <StatusPill tone={STALE_TONE[live.level]}>
          <span className="space-tabular" style={live.level === 'critical' ? { fontWeight: 600 } : undefined}>
            unreachable for at least {formatDuration(live.atLeastMs)}
          </span>
        </StatusPill>
      )
      : live.state === 'stale'
        ? (
          <StatusPill tone={STALE_TONE[live.level]}>
            <span className="space-tabular" style={live.level === 'critical' ? { fontWeight: 600 } : undefined}>
              no heartbeat for {formatDuration(live.silentMs)}
            </span>
          </StatusPill>
        )
        : <StatusPill tone="neutral">never reported</StatusPill>;

  return (
    <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{tooltip}</span>}>
      <span style={{ display: 'inline-flex', maxWidth: '100%' }}>{pill}</span>
    </Tooltip>
  );
}

function renderReconciler(node: NodeView, nowMs: number) {
  if (node.role === 'cluster') {
    return <Text type="secondary">-</Text>;
  }
  const renderCell = (primary: ReactNode) => {
    const trigger = node.reconcile_trigger;
    const reasons = triggerReasons(node);
    if (node.read_state_error) {
      return (
        <Space size={4} wrap>
          {primary}
          <Tooltip title={`could not read the reconcile trigger: ${node.read_state_error}`}>
            <span style={{ display: 'inline-flex' }}><StatusPill tone="neutral">trigger unknown</StatusPill></span>
          </Tooltip>
        </Space>
      );
    }
    if (!trigger) {
      return primary;
    }
    const failed = !!trigger.dead_at || !!trigger.last_error || !!trigger.dead_reason;
    const reasonText = reasons.length > 0
      ? reasons.map(formatReasonLabel).join('\n')
      : 'unspecified';
    const tooltip = [
      `reasons:\n${reasonText}`,
      `requested: ${new Date(trigger.requested_at).toLocaleString()}`,
      `next attempt: ${new Date(trigger.next_attempt_at).toLocaleString()}`,
      `attempts: ${trigger.attempts}`,
      trigger.claimed_at ? `claimed: ${new Date(trigger.claimed_at).toLocaleString()}` : null,
      trigger.last_error ? `last error: ${trigger.last_error}` : null,
      trigger.dead_at ? `dead at: ${new Date(trigger.dead_at).toLocaleString()}` : null,
      trigger.dead_reason ? `dead reason: ${trigger.dead_reason}` : null,
    ]
      .filter(Boolean)
      .join('\n');
    return (
      <Space size={4} wrap>
        {primary}
        <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{tooltip}</span>}>
          <span style={{ display: 'inline-flex' }}>
            <StatusPill tone={failed ? 'negative' : 'info'}>
              <span className="space-tabular">queued {reasons.length || 1}</span>
            </StatusPill>
          </span>
        </Tooltip>
      </Space>
    );
  };
  if (!node.status?.health) {
    return renderCell(<Text type="secondary">not loaded</Text>);
  }
  if (!node.status.health.reachable) {
    return renderCell(
      <Tooltip title={node.status.health.error || 'node-api is not reachable'}>
        <span style={{ display: 'inline-flex' }}>
          <StatusPill tone="negative">
            <span className="space-tabular">{formatIsoAge(node.status.observed_at, nowMs)}</span>
          </StatusPill>
        </span>
      </Tooltip>,
    );
  }
  const nodeCtl = node.status.health.node_ctl;
  if (!nodeCtl || !nodeCtl.reachable) {
    return renderCell(
      <Tooltip title={nodeCtl?.error || 'node-ctl status is not available'}>
        <span style={{ display: 'inline-flex' }}>
          <StatusPill tone="negative">
            <span className="space-tabular">{formatIsoAge(node.status.observed_at, nowMs)}</span>
          </StatusPill>
        </span>
      </Tooltip>,
    );
  }
  const status =
    nodeCtl.reconciliations.find((entry) => entry.name === 'network-policies') ||
    nodeCtl.reconciliations[0];
  if (!status) {
    return renderCell(<StatusPill tone="positive">never</StatusPill>);
  }
  const failed = !!status.last_error;
  const eventAt = failed
    ? status.last_completed_at_unix_secs
    : status.last_success_at_unix_secs || status.last_completed_at_unix_secs;
  const stale = isReconciliationStale(status, nowMs);
  const current = status.running ? 'reconciling' : failed ? 'failing' : stale ? 'stale' : 'ok';
  const tooltip = [
    `current: ${current}`,
    `${failed ? 'next retry' : 'next due'}: ${formatUnixTime(status.next_due_at_unix_secs)}`,
    failed ? `last failure: ${status.last_error}` : null,
  ]
    .filter(Boolean)
    .join('\n');
  const tone: SemanticTone = failed || stale ? 'negative' : 'positive';

  return renderCell(
    <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{tooltip}</span>}>
      <span style={{ display: 'inline-flex' }}>
        <StatusPill tone={tone}>
          <span className="space-tabular">{eventAt ? formatUnixAge(eventAt, nowMs) : 'never'}</span>
        </StatusPill>
      </span>
    </Tooltip>,
  );
}

export default function NodesPage() {
  const { message, modal } = App.useApp();
  const { substrate } = useAuth();
  const [selectedNode, setSelectedNode] = useState<NodeView | null>(null);
  const [sandboxPage, setSandboxPage] = useState<NodeSandboxPage | null>(null);
  const [loadingSandboxes, setLoadingSandboxes] = useState(false);
  const [sandboxError, setSandboxError] = useState<string | null>(null);
  const sandboxRequest = useRef(0);

  const [registerModalOpen, setRegisterModalOpen] = useState(false);
  const [registeringNode, setRegisteringNode] = useState(false);

  const loadNodeSandboxes = async (node: NodeView, after?: string) => {
    const request = ++sandboxRequest.current;
    setSelectedNode(node);
    setLoadingSandboxes(true);
    setSandboxError(null);
    setSandboxPage(null);
    try {
      const params = new URLSearchParams();
      if (after) params.set('after', after);
      const page = await adminApi.get<NodeSandboxPage>(`/v1/nodes/${node.id}/sandboxes?${params}`);
      if (request === sandboxRequest.current) setSandboxPage(page);
    } catch (err) {
      if (request === sandboxRequest.current) setSandboxError(err instanceof Error ? err.message : 'Could not load sandboxes');
    } finally {
      if (request === sandboxRequest.current) setLoadingSandboxes(false);
    }
  };

  const [nodes, setNodes] = useState<NodeRow[]>([]);
  const [nodesLoaded, setNodesLoaded] = useState(false);
  const [nodesError, setNodesError] = useState<string | null>(null);
  const nodesReadTracker = useRef(new NodesReadTracker());
  const [drainCandidates, setDrainCandidates] = useState<NodeRow[] | null>(null);
  const drainCandidatesRef = useRef<NodeRow[] | null>(null);
  const [loadingDrainCandidates, setLoadingDrainCandidates] = useState(false);
  const loadingDrainCandidatesRef = useRef(false);
  const [refreshingDrainCandidates, setRefreshingDrainCandidates] = useState(false);
  const refreshingDrainCandidatesRef = useRef(false);
  const [drainCandidatesError, setDrainCandidatesError] = useState<string | null>(null);
  const [drainabilityFallback, setDrainabilityFallback] = useState(false);
  const drainCandidatesReadTracker = useRef(new NodesReadTracker());
  const drainCandidatesAbortRef = useRef<AbortController | null>(null);
  const drainCandidatesPacer = useRef(new DrainCandidatesPollPacer(VIEW_REFRESH_STALE_MS));
  const [occupancy, setOccupancy] = useState<Map<string, RowOccupancy>>(() => new Map());
  const [occupancyPending, setOccupancyPending] = useState<Set<string>>(() => new Set());
  const [occupancyFill] = useState(occupancyFills);
  const occupancyTargets = useRef<string[]>([]);
  const [tablePage, setTablePage] = useState({ current: 1, pageSize: NODES_PAGE_SIZE });
  const occupancyText = (node: NodeView, count: 'sandboxes_active' | 'sandboxes_local_snapshots') => {
    const row = occupancy.get(node.id);
    if (row?.counted) return String(row.counted[count] ?? 'not computed');
    if (row?.unavailable) return 'unavailable';
    return occupancyPending.has(node.id) ? 'counting' : 'not computed';
  };
  const [loadingNodes, setLoadingNodes] = useState(true);
  const loadingNodesRef = useRef(true);
  const [drainingNodeId, setDrainingNodeId] = useState<string | null>(null);
  const [undrainingNodeId, setUndrainingNodeId] = useState<string | null>(null);
  const [deletingNodeId, setDeletingNodeId] = useState<string | null>(null);
  const [reconcilingNodeId, setReconcilingNodeId] = useState<string | null>(null);
  const [refreshingNodeStatus, setRefreshingNodeStatus] = useState(false);
  const refreshingNodeStatusRef = useRef(false);
  const [refreshCooldown, setRefreshCooldown] = useState(false);
  const refreshCooldownRef = useRef(false);
  const refreshCooldownTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const [roleFilter, setRoleFilter] = useState<NodeRole | 'all'>('all');
  const [heartbeatFilter, setHeartbeatFilter] = useState<'all' | 'stale' | 'fresh'>('all');
  const [triageTab, setTriageTab] = useState<NodeTriageTab>('all');
  const triageTabRef = useRef<NodeTriageTab>(triageTab);
  triageTabRef.current = triageTab;
  const [searchQuery, setSearchQuery] = useState('');
  const [sort, setSort] = useState<{ key: NodeSortKey; order: NodeSortOrder } | null>(null);
  const [typedAction, setTypedAction] = useState<{ node: NodeView; item: NodeAction } | null>(null);
  const openTypedAction = (node: NodeView, item: NodeAction) => {
    setTypedAction({ node, item });
  };
  const [nodeAgeReferenceMs, setNodeAgeReferenceMs] = useState(() => Date.now());
  const [previewAll, setPreviewAll] = useState<{ total: number; rows: (PreviewRow | undefined)[]; running: boolean; scopeKey: string } | null>(null);
  const [previewDetails, setPreviewDetails] = useState<{ name: string; row: PreviewRow } | null>(null);
  const previewAllAbort = useRef<AbortController | null>(null);

  useEffect(() => {
    occupancyFill.open();
    return () => {
      previewAllAbort.current?.abort();
      occupancyFill.close();
    };
  }, []);

  const [form] = Form.useForm();
  const selectedRole = Form.useWatch('role', form) as NodeRole | undefined;
  const endpointPlaceholder =
    selectedRole === 'cluster'
      ? '10.0.0.12:9800'
      : selectedRole === 'builder'
        ? '10.0.0.12:9801'
        : '10.0.0.12:9802';

  const nodeRefreshKey = NODE_STATUS_REFRESH_KEY_PREFIX;
  const drainCandidatesRefreshKey = `${nodeRefreshKey}:drain-candidates`;

  const startRefreshCooldown = () => {
    refreshCooldownRef.current = true;
    setRefreshCooldown(true);
    if (refreshCooldownTimerRef.current) {
      clearTimeout(refreshCooldownTimerRef.current);
    }
    refreshCooldownTimerRef.current = setTimeout(() => {
      refreshCooldownRef.current = false;
      setRefreshCooldown(false);
      refreshCooldownTimerRef.current = null;
    }, REFRESH_CLICK_COOLDOWN_MS);
  };

  const fetchAdminNodes = async () => {
    const params = new URLSearchParams({ include_occupancy: 'false' });
    return withTimeout(OCCUPANCY_READ_TIMEOUT_MS, (signal) => (
      adminApi.get<AdminNodeWithDrainability[]>(`/v1/nodes?${params.toString()}`, { signal })
    ));
  };

  const buildNodeView = (admin: AdminNodeWithDrainability): NodeRow => ({
    id: admin.id,
    name: admin.name,
    address: admin.address,
    node_api_endpoint: admin.node_api_endpoint,
    role: admin.role as NodeRole,
    managed_by: admin.managed_by,
    state: admin.state,
    scheduling_status: admin.scheduling_status,
    scheduling_reason: admin.scheduling_reason,
    drain_phase: admin.drain_phase,
    drain_mode: admin.drain_mode,
    drain_started_at: admin.drain_started_at,
    drain_last_error: admin.drain_last_error,
    drain_engine: admin.drain_engine,
    drain: admin.drain,
    sandboxes_active: admin.sandboxes_active,
    sandboxes_local_snapshots: admin.sandboxes_local_snapshots,
    last_heartbeat: admin.last_heartbeat,
    created_at: admin.created_at,
    updated_at: admin.updated_at,
    deleted_at: admin.deleted_at,
    network_slots: admin.network_slots,
    status: admin.status,
    reconcile_trigger: admin.reconcile_trigger ?? null,
    read_state_error: admin.read_state_error ?? null,
    cordoned: admin.cordoned,
    k8s_node_name: admin.k8s_node_name ?? null,
    k8s_node_present: admin.k8s_node_present,
    node_group_id: admin.node_group_id,
    runtime_installations: admin.runtime_installations,
    instance_id: admin.instance_id ?? null,
    drainability: admin.drainability ?? null,
  });

  const loadDrainCandidates = async ({
    showLoading = true,
    suppressError = false,
  }: { showLoading?: boolean; suppressError?: boolean } = {}): Promise<'ok' | 'superseded' | 'failed'> => {
    const { request } = drainCandidatesReadTracker.current.start(showLoading);
    const tabSignal = drainCandidatesAbortRef.current?.signal;
    if (showLoading) setLoadingDrainCandidates(true);
    try {
      const { data: adminNodes, fellBack, readAtMs } = await fetchBoundedDrainCandidates(
        (signal) =>
          adminApi.get<AdminNodeWithDrainability[]>(
            `/v1/nodes?role=worker&sort=drainability&long_runner_age_hours=${DRAINABILITY_LONG_RUNNER_HOURS}`,
            { signal: tabSignal ? AbortSignal.any([signal, tabSignal]) : signal },
          ),
        (signal) =>
          adminApi.get<AdminNodeWithDrainability[]>(
            '/v1/nodes?role=worker&include_occupancy=false',
            { signal: tabSignal ? AbortSignal.any([signal, tabSignal]) : signal },
          ),
        OCCUPANCY_READ_TIMEOUT_MS,
        withTimeout,
        Date.now,
        tabSignal,
      );
      if (tabSignal?.aborted) return 'superseded';
      const next = adminNodes.map((admin) => buildNodeView(admin));
      const { isLatest, publish } = drainCandidatesReadTracker.current.succeed(request, readAtMs);
      if (publish) {
        setDrainCandidates((previous) => (previous ? mergeNodesMonotonic(previous, next) : next));
        setDrainabilityFallback(fellBack || (next.length > 0 && next.every((node) => !node.drainability)));
        setNodeAgeReferenceMs(Date.now());
      }
      if (!isLatest) return 'superseded';
      setDrainCandidatesError(null);
      drainCandidatesPacer.current.recordSuccess();
      markViewRefreshed(drainCandidatesRefreshKey);
      return 'ok';
    } catch (err: any) {
      if (tabSignal?.aborted || !drainCandidatesReadTracker.current.isLatest(request)) return 'superseded';
      const reason = err?.message || 'Failed to load drain candidates';
      setDrainCandidatesError(reason);
      drainCandidatesPacer.current.recordFailure(Date.now());
      if (!suppressError) message.error(reason);
      return 'failed';
    } finally {
      const { isLatest, loading } = drainCandidatesReadTracker.current.settle(request);
      if (isLatest) {
        setLoadingDrainCandidates(loading);
      }
    }
  };

  const fillOccupancyTargets = (abort: AbortSignal) => {
    const ids = occupancyTargets.current;
    setOccupancyPending(new Set(ids));
    return fillOccupancy(
      ids,
      (id) => withTimeout(OCCUPANCY_READ_TIMEOUT_MS, (signal) => (
        adminApi.get<AdminNodeResponse>(occupancyPath(id), { signal: AbortSignal.any([signal, abort]) })
      )),
      (id, result) => {
        setOccupancy((current) => new Map(current).set(id, settleOccupancy(current.get(id), result, Date.now())));
        setOccupancyPending((current) => {
          const next = new Set(current);
          next.delete(id);
          return next;
        });
      },
      runBounded,
      abort,
    );
  };
  const loadOccupancy = () => occupancyFill.restart(fillOccupancyTargets);

  const loadNodes = async ({
    showLoading = true,
    suppressError = false,
  }: { showLoading?: boolean; suppressError?: boolean } = {}): Promise<'ok' | 'superseded'> => {
    const { request } = nodesReadTracker.current.start(showLoading);
    const readAtMs = Date.now();
    if (showLoading) setLoadingNodes(true);
    try {
      const adminNodes = await fetchAdminNodes();
      const next = adminNodes.map((admin) => buildNodeView(admin));
      const { isLatest, publish } = nodesReadTracker.current.succeed(request, readAtMs);
      if (publish) {
        setNodes((previous) => mergeNodesMonotonic(previous, next));
        setNodesLoaded(true);
        setNodeAgeReferenceMs(Date.now());
      }
      if (!isLatest) return 'superseded';
      setNodesError(null);
      return 'ok';
    } catch (err: any) {
      if (!nodesReadTracker.current.isLatest(request)) return 'superseded';
      const reason = err?.message || 'Failed to load fleet nodes';
      setNodesError(reason);
      if (!suppressError) message.error(reason);
      throw err;
    } finally {
      const { isLatest, loading } = nodesReadTracker.current.settle(request);
      if (isLatest) setLoadingNodes(loading);
    }
  };

  const refreshActiveNodes = async ({
    showLoading = false,
    suppressError = false,
  }: { showLoading?: boolean; suppressError?: boolean } = {}) => {
    const tasks: Promise<unknown>[] = [loadNodes({ showLoading, suppressError })];
    const onDrainCandidatesTab = triageTabRef.current === 'drain_candidates';
    if (onDrainCandidatesTab || drainCandidatesRef.current !== null) {
      tasks.push(
        loadDrainCandidates({
          showLoading: false,
          suppressError: suppressError || !onDrainCandidatesTab,
        }),
      );
    }
    await Promise.all(tasks);
  };

  const maybeRefreshNodes = () => {
    if (document.hidden) return;
    if (!loadingNodesRef.current && !refreshingNodeStatusRef.current) {
      void runLockedViewRefresh(
        nodeRefreshKey,
        async () => {
          const outcome = await loadNodes({ showLoading: false, suppressError: true });
          if (outcome !== 'ok') {
            throw new Error(`Nodes refresh ${outcome}`);
          }
        },
        { staleMs: VIEW_REFRESH_STALE_MS },
      ).catch(() => {});
    }
    if (
      triageTabRef.current === 'drain_candidates'
      && !loadingDrainCandidatesRef.current
      && !refreshingDrainCandidatesRef.current
      && drainCandidatesPacer.current.canPoll(Date.now())
    ) {
      void runLockedViewRefresh(
        drainCandidatesRefreshKey,
        async () => {
          const outcome = await loadDrainCandidates({ showLoading: false, suppressError: true });
          if (outcome !== 'ok') {
            throw new Error(`Drain candidates refresh ${outcome}`);
          }
        },
        { staleMs: VIEW_REFRESH_STALE_MS },
      ).catch(() => {});
    }
  };

  useEffect(() => {
    loadingNodesRef.current = loadingNodes;
  }, [loadingNodes]);

  useEffect(() => {
    drainCandidatesRef.current = drainCandidates;
  }, [drainCandidates]);

  useEffect(() => {
    loadingDrainCandidatesRef.current = loadingDrainCandidates;
  }, [loadingDrainCandidates]);

  useEffect(() => {
    refreshingNodeStatusRef.current = refreshingNodeStatus;
  }, [refreshingNodeStatus]);

  useEffect(() => {
    refreshingDrainCandidatesRef.current = refreshingDrainCandidates;
  }, [refreshingDrainCandidates]);

  useEffect(() => {
    void loadNodes()
      .then((outcome) => {
        if (outcome === 'ok') markViewRefreshed(nodeRefreshKey);
      })
      .catch(() => {});
    const interval = setInterval(maybeRefreshNodes, VIEW_REFRESH_INTERVAL_MS);
    const occupancyInterval = setInterval(() => {
      if (document.hidden) return;
      occupancyFill.poll(fillOccupancyTargets);
    }, OCCUPANCY_REFRESH_MS);
    const clockInterval = setInterval(() => {
      if (!document.hidden) setNodeAgeReferenceMs(Date.now());
    }, 1000);
    const onVisible = () => {
      if (!document.hidden) setNodeAgeReferenceMs(Date.now());
    };
    document.addEventListener('visibilitychange', onVisible);
    return () => {
      clearInterval(interval);
      clearInterval(occupancyInterval);
      clearInterval(clockInterval);
      document.removeEventListener('visibilitychange', onVisible);
    };
  }, []);

  useEffect(() => {
    if (triageTab === 'drain_candidates') {
      setSort(null);
      const controller = new AbortController();
      drainCandidatesAbortRef.current?.abort();
      drainCandidatesAbortRef.current = controller;
      void loadDrainCandidates({ showLoading: drainCandidates === null });
      return () => {
        controller.abort();
        if (drainCandidatesAbortRef.current === controller) {
          drainCandidatesAbortRef.current = null;
        }
      };
    }
    return undefined;
  }, [triageTab]);

  useEffect(() => () => {
    if (refreshCooldownTimerRef.current) {
      clearTimeout(refreshCooldownTimerRef.current);
    }
  }, []);

  const refreshNodeStatus = async (force: boolean) => {
    if (triageTabRef.current === 'drain_candidates') {
      // Refresh the regular fleet list in parallel without blocking candidate
      // updates or keeping the candidate Refresh control spinning if it stalls.
      void loadNodes({ showLoading: false, suppressError: true })
        .then((outcome) => {
          if (outcome === 'ok') markViewRefreshed(nodeRefreshKey);
        })
        .catch(() => {});
      refreshingDrainCandidatesRef.current = true;
      setRefreshingDrainCandidates(true);
      try {
        const candidatesResult = await loadDrainCandidates({ showLoading: false, suppressError: true });
        if (candidatesResult === 'failed') {
          message.error('Failed to refresh drain candidates');
          return;
        }
        if (candidatesResult === 'superseded') {
          return;
        }
        void loadOccupancy();
        if (force) {
          message.success('Drain candidates refreshed');
        }
      } finally {
        refreshingDrainCandidatesRef.current = false;
        setRefreshingDrainCandidates(false);
      }
      return;
    }

    refreshingNodeStatusRef.current = true;
    setRefreshingNodeStatus(true);
    try {
      const nodesResult = await loadNodes({ showLoading: false, suppressError: true });
      if (nodesResult === 'superseded') {
        return;
      }
      markViewRefreshed(nodeRefreshKey);
      void loadOccupancy();
      if (force) {
        message.success('Nodes refreshed');
      }
    } catch (err: any) {
      message.error(err?.message || 'Failed to refresh nodes');
    } finally {
      refreshingNodeStatusRef.current = false;
      setRefreshingNodeStatus(false);
    }
  };

  const handleCreate = async (values: {
    name?: string;
    address?: string;
    node_api_endpoint: string;
    role: NodeRole;
    verify?: boolean;
  }) => {
    setRegisteringNode(true);
    try {
      await adminApi.post('/v1/nodes', {
        name: values.name?.trim() || undefined,
        address: values.address?.trim() || undefined,
        node_api_endpoint: values.node_api_endpoint.trim(),
        role: values.role,
        verify: values.verify ?? true,
      });
      form.resetFields();
      form.setFieldsValue({ role: 'worker', verify: true });
      setRegisterModalOpen(false);
      await refreshActiveNodes({ showLoading: false });
      void loadOccupancy();
      message.success('Node registered');
    } catch (err: any) {
      message.error(err.message);
    } finally {
      setRegisteringNode(false);
    }
  };

  const handleDelete = async (id: string) => {
    setDeletingNodeId(id);
    try {
      await adminApi.delete(`/v1/nodes/${id}`);
      await refreshActiveNodes({ showLoading: false });
      void loadOccupancy();
      message.success('Node deleted');
    } catch (err: any) {
      message.error(err.message);
    } finally {
      setDeletingNodeId(null);
    }
  };

  const handleReconcileNetworkPolicy = async (id: string) => {
    const node = activeSourceNodes.find((item) => item.id === id) ?? nodes.find((item) => item.id === id);
    const disabledReason = node ? reconcileUnavailableReason(node) : null;
    if (disabledReason) {
      message.warning(disabledReason);
      return;
    }
    setReconcilingNodeId(id);
    try {
      await adminApi.post(`/v1/nodes/${id}/network-policy:reconcile`);
      await refreshActiveNodes({ showLoading: false });
      void loadOccupancy();
      message.success('Network policy reconcile queued');
    } catch (err: any) {
      message.error(err.message);
    } finally {
      setReconcilingNodeId(null);
    }
  };

  const handleDrain = async (id: string, mode: DrainMode) => {
    setDrainingNodeId(id);
    try {
      await adminApi.post(`/v1/nodes/${id}:drain`, { mode });
      message.success('Node drain initiated; waiting for resident sandboxes to leave');
    } catch (err: any) {
      message.error(err.message);
    } finally {
      setDrainingNodeId(null);
      void refreshActiveNodes({ showLoading: false }).catch(() => {});
      void loadOccupancy();
    }
  };

  const handleUndrain = async (id: string) => {
    setUndrainingNodeId(id);
    try {
      await adminApi.post(`/v1/nodes/${id}:undrain`);
      message.success('Node undrain initiated');
    } catch (err: any) {
      message.error(err.message);
    } finally {
      setUndrainingNodeId(null);
      void refreshActiveNodes({ showLoading: false }).catch(() => {});
      void loadOccupancy();
    }
  };

  const handleTypedAction = async (node: NodeView, item: NodeAction) => {
    try {
      await adminApi.post(`/v1/nodes/${node.id}:${item.action}`, item.body);
      message.success(`${item.label} requested`);
    } catch (err: any) {
      const v2 = isV2Drain(node) || isV2DrainBody(item.body);
      const holdOnly = isV2DrainBody(item.body) && !(item.body as { engine?: unknown }).engine;
      const refused = item.action === 'terminate'
        ? terminateRefusal(err)
        : v2 && item.action === 'drain' ? (holdOnly ? v2HoldRefusal(err) : null) ?? v2DrainRefusal(err) : null;
      if (refused) {
        modal.error({
          title: refused.title,
          width: 560,
          content: (
            <ul style={{ margin: 0, paddingInlineStart: 20 }}>
              {refused.reasons.map((reason) => <li key={reason}>{reason}</li>)}
            </ul>
          ),
        });
      } else {
        message.error(err?.message || `${item.label} failed`);
      }
    } finally {
      void refreshActiveNodes({ showLoading: false }).catch(() => {});
      void loadOccupancy();
    }
  };

  // Fleet summary metrics across loaded nodes.
  const fleetCounts = useMemo(() => {
    let workers = 0;
    let workersReady = 0;
    let builders = 0;
    let clusters = 0;
    let ready = 0;
    let draining = 0;
    let stale = 0;
    let quarantinedSlots = 0;
    let degradedSlots = 0;
    let nodesWithUnhealthySlots = 0;
    for (const node of nodes) {
      if (node.role === 'worker') {
        workers += 1;
        if (isNodeReady(node, nodeAgeReferenceMs)) workersReady += 1;
      } else if (node.role === 'builder') {
        builders += 1;
      } else if (node.role === 'cluster') {
        clusters += 1;
      }
      if (isNodeDrainingOrCordoned(node)) draining += 1;
      if (isNodeStale(node, nodeAgeReferenceMs)) stale += 1;
      if (isNodeReady(node, nodeAgeReferenceMs)) ready += 1;
      const quarantined = node.network_slots?.quarantined ?? 0;
      const degraded = node.network_slots?.degraded ?? 0;
      if (quarantined + degraded > 0) {
        quarantinedSlots += quarantined;
        degradedSlots += degraded;
        nodesWithUnhealthySlots += 1;
      }
    }
    const roleParts = [
      workers ? `${workers} worker` : null,
      builders ? `${builders} builder` : null,
      clusters ? `${clusters} cluster` : null,
    ].filter(Boolean);
    return {
      total: nodes.length,
      workers,
      workersReady,
      ready,
      draining,
      stale,
      unhealthySlots: quarantinedSlots + degradedSlots,
      quarantinedSlots,
      degradedSlots,
      nodesWithUnhealthySlots,
      roleSummary: roleParts.length > 0 ? roleParts.join(' · ') : 'No nodes registered',
    };
  }, [nodes, nodeAgeReferenceMs]);

  const activeSourceNodes = triageTab === 'drain_candidates' ? (drainCandidates ?? []) : nodes;

  const normalizedQuery = searchQuery.trim().toLowerCase();
  const visibleNodes = useMemo(() => activeSourceNodes.filter((node) => {
    if (triageTab !== 'drain_candidates' && roleFilter !== 'all' && node.role !== roleFilter) return false;
    if (triageTab === 'ready' && !isNodeReady(node, nodeAgeReferenceMs)) return false;
    if (triageTab === 'draining' && !isNodeDrainingOrCordoned(node)) return false;
    if (triageTab === 'stale' && !isNodeStale(node, nodeAgeReferenceMs)) return false;
    if (heartbeatFilter !== 'all') {
      if (node.role === 'cluster') return false;
      if (isNodeHeartbeatStale(node, nodeAgeReferenceMs) !== (heartbeatFilter === 'stale')) return false;
    }
    if (normalizedQuery) {
      const hay = [
        node.name,
        node.id,
        node.address,
        node.node_api_endpoint,
        node.instance_id,
        node.node_group_id,
      ]
        .filter(Boolean)
        .join(' ')
        .toLowerCase();
      if (!hay.includes(normalizedQuery)) return false;
    }
    return true;
  }), [activeSourceNodes, triageTab, roleFilter, heartbeatFilter, normalizedQuery, nodeAgeReferenceMs]);

  const sortFacts = (node: NodeRow): NodeSortFacts => ({
    liveness: node.role === 'cluster' ? null : nodeLiveness(node, nodeAgeReferenceMs),
  });
  const sortedNodes: NodeRow[] = sort
    ? (sortNodes(visibleNodes, sort.key, sort.order, sortFacts) as NodeRow[])
    : triageTab === 'drain_candidates'
      ? visibleNodes
      : (sortNodes(visibleNodes, null, null, sortFacts) as NodeRow[]);
  const tableCurrent = Math.min(tablePage.current, Math.max(1, Math.ceil(visibleNodes.length / tablePage.pageSize)));
  const pageNodes = useMemo(() => {
    const start = (tableCurrent - 1) * tablePage.pageSize;
    return sortedNodes.slice(start, start + tablePage.pageSize);
  }, [sortedNodes, tableCurrent, tablePage.pageSize]);
  const pageWorkers = useMemo(
    () => pageNodes.filter((node) => node.role === 'worker'),
    [pageNodes],
  );
  const pageWorkersScopeKey = useMemo(
    () => [...pageWorkers.map((node) => node.id)].sort().join(','),
    [pageWorkers],
  );
  const pageTargets = pageOccupancyTargets(sortedNodes, tableCurrent, tablePage.pageSize);

  useEffect(() => {
    occupancyTargets.current = pageTargets;
  }, [pageTargets.join(',')]);

  const pageTargetsKey = [...pageTargets].sort().join(',');
  useEffect(() => {
    loadOccupancy();
  }, [pageTargetsKey]);

  // Retire the page-scoped preview batch whenever pagination, sorting, filters,
  // or a ranked refresh changes the visible worker set so the progress banner
  // never describes a different page's workers.
  useEffect(() => {
    setPreviewAll((current) => {
      if (!current || current.scopeKey === pageWorkersScopeKey) return current;
      previewAllAbort.current?.abort();
      return null;
    });
  }, [pageWorkersScopeKey]);

  const startPreviewAll = () => {
    previewAllAbort.current?.abort();
    const abort = new AbortController();
    previewAllAbort.current = abort;
    const targets = pageWorkers.slice(0, tablePage.pageSize);
    const scopeKey = pageWorkersScopeKey;
    setPreviewAll({ total: targets.length, rows: [], running: true, scopeKey });
    void runBounded(
      targets,
      PREVIEW_ALL_CONCURRENCY,
      (node) => withTimeout(DRAIN_PREVIEW_TIMEOUT_MS, (signal) => (
        adminApi.get<DrainPreview>(previewPath(node.id), { signal: AbortSignal.any([signal, abort.signal]) })
      )),
      (index, result) => {
        if (abort.signal.aborted) return;
        setPreviewAll((current) => {
          if (!current || previewAllAbort.current !== abort || abort.signal.aborted) return current;
          const rows = [...current.rows];
          rows[index] = previewRow(targets[index], result);
          return { ...current, rows };
        });
      },
      abort.signal,
    ).then(() => {
      if (previewAllAbort.current === abort) {
        setPreviewAll((current) => (current ? { ...current, running: false } : current));
      }
    });
  };

  const sortable = (key: NodeSortKey) => ({
    key,
    sorter: true,
    sortOrder: sort?.key === key ? sort.order : null,
  });
  const onSortChange = (sorter: SorterResult<NodeRow> | SorterResult<NodeRow>[]) => {
    const chosen = Array.isArray(sorter) ? sorter[0] : sorter;
    const key = chosen?.columnKey;
    setSort(chosen?.order && isNodeSortKey(key) ? { key, order: chosen.order } : null);
  };

  const stopPreviewAll = () => {
    previewAllAbort.current?.abort();
    setPreviewAll((current) => (current ? { ...current, running: false } : current));
  };

  const activePreviewAll = previewAll && previewAll.scopeKey === pageWorkersScopeKey ? previewAll : null;
  const readinessRows = activePreviewAll?.rows.filter((row): row is PreviewRow => row !== undefined) ?? [];
  const readinessByNode = new Map(readinessRows.map((row) => [row.nodeId, row]));

  const renderPreviewBadge = (record: NodeRow) => {
    const preview = record.role === 'worker' ? readinessByNode.get(record.id) : undefined;
    if (record.role !== 'worker' || (!preview && !activePreviewAll)) return null;
    return (
      <div data-readiness-node={record.id} style={{ overflowWrap: 'anywhere' }}>
        <ReadinessBadge result={preview?.readiness} failure={preview?.failure} />
        {preview?.readiness.verdict === 'unknown' && (
          preview.failure || preview.readiness.reasons.length || preview.readiness.pending?.length || preview.readiness.blocked?.length
        ) ? (
          <Button
            size="small"
            type="link"
            className={styles.action}
            style={{ marginLeft: 4 }}
            aria-label={`View details: drain readiness for ${shownName(record)}`}
            onClick={() => setPreviewDetails({ name: shownName(record), row: preview })}
          >
            View details
          </Button>
        ) : null}
      </div>
    );
  };

  const isDrainCandidatesMode = triageTab === 'drain_candidates';

  const sourceLoaded = isDrainCandidatesMode ? drainCandidates !== null : nodesLoaded;
  const rowActions = (record: NodeRow) => {
    const target = record.name ? `${record.name} · ${record.id}` : record.id;
    const offered = nodeActions(record, substrate);
    const gentleDrain = offered.find((a) => a.label === 'Drain');
    const forcedDrain = offered.find((a) => a.label === 'Forced drain' || a.label === 'End hold now');
    const terminate = offered.find((a) => a.action === 'terminate');
    const canUndrain = offered.some((a) => a.action === 'undrain');
    return (
      <Space size={2} wrap>
        {(record.role === 'worker' || record.role === 'builder') && (
          <Tooltip title={reconcileUnavailableReason(record) || 'Reconcile network policies'}>
            <Button
              type="text"
              size="small"
              icon={<IconRefresh size={16} stroke={1.75} />}
              aria-label="Reconcile network policies"
              loading={reconcilingNodeId === record.id}
              disabled={!!reconcileUnavailableReason(record)}
              onClick={() => handleReconcileNetworkPolicy(record.id)}
            />
          </Tooltip>
        )}
        {gentleDrain && (
          <ConfirmAction
            title={`Drain node ${target}?`}
            description={gentleDrain.confirm}
            okText="Drain"
            okType="danger"
            onConfirm={() => handleDrain(record.id, 'gentle')}
          >
            <Button
              type="text"
              size="small"
              title="Drain"
              icon={<IconPlayerPause size={16} stroke={1.75} />}
              aria-label="Drain"
              loading={drainingNodeId === record.id}
            />
          </ConfirmAction>
        )}
        {forcedDrain && (
          <Tooltip
            title={forcedDrain.label === 'End hold now'
              ? "End the v2 drain's hold now"
              : record.drain_phase === 'draining' ? 'Switch to a forced drain' : 'Forced drain'}
          >
            <Button
              type="text"
              size="small"
              danger
              icon={<IconBolt size={16} stroke={1.75} />}
              aria-label={forcedDrain.label}
              onClick={() => openTypedAction(record, forcedDrain)}
            />
          </Tooltip>
        )}
        {canUndrain && (
          <Tooltip title="Undrain">
            <Button
              type="text"
              size="small"
              icon={<IconPlayerPlay size={16} stroke={1.75} />}
              aria-label="Undrain"
              loading={undrainingNodeId === record.id}
              onClick={() => handleUndrain(record.id)}
            />
          </Tooltip>
        )}
        {terminate && (
          <Tooltip title="Terminate">
            <Button
              type="text"
              size="small"
              danger
              icon={<IconPower size={16} stroke={1.75} />}
              aria-label="Terminate"
              onClick={() => openTypedAction(record, terminate)}
            />
          </Tooltip>
        )}
        {record.managed_by === 'space' ? (
          <ConfirmAction
            title={`Delete node ${target}?`}
            okText="Delete"
            okType="danger"
            onConfirm={() => handleDelete(record.id)}
          >
            <Button
              type="text"
              size="small"
              danger
              title="Delete"
              icon={<IconTrash size={16} stroke={1.75} />}
              loading={deletingNodeId === record.id}
              aria-label="Delete"
            />
          </ConfirmAction>
        ) : (
          <Tooltip title="Lifecycle managed by Kubernetes">
            <Text type="secondary">-</Text>
          </Tooltip>
        )}
      </Space>
    );
  };

  const nodeColumns: ColumnsType<NodeRow> = [
    {
      title: 'Node',
      fixed: 'left',
      dataIndex: 'name',
      width: 156,
      ...sortable('name'),
      render: (name: string | null, record) => {
        const metaParts = [record.address, record.instance_id, record.node_group_id].filter(Boolean);
        return (
          <Space orientation="vertical" size={1} style={{ width: '100%', minWidth: 0 }}>
            <Link
              href={`/dashboard/nodes/${record.id}`}
              className={styles.target}
              style={{
                fontWeight: 500,
                display: 'block',
                overflow: 'hidden',
                textOverflow: 'ellipsis',
                whiteSpace: 'nowrap',
              }}
              title={name || record.id}
            >
              {name || record.id.slice(0, 8)}
            </Link>
            {metaParts.length > 0 ? (
              <Tooltip title={metaParts.join(' · ')}>
                <Text
                  type="secondary"
                  className="space-mono space-tabular"
                  style={{
                    fontSize: 'var(--type-caption)',
                    display: 'block',
                    overflow: 'hidden',
                    textOverflow: 'ellipsis',
                    whiteSpace: 'nowrap',
                  }}
                >
                  {record.address || record.instance_id || record.node_group_id}
                </Text>
              </Tooltip>
            ) : null}
          </Space>
        );
      },
    },
    {
      title: 'Role',
      dataIndex: 'role',
      width: 96,
      ...sortable('role'),
      render: (role: NodeRole, record) => (
        <Space orientation="vertical" size={2}>
          <StatusPill tone={roleTone(role)}>{role}</StatusPill>
          <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>{record.managed_by}</Text>
        </Space>
      ),
    },
    {
      title: 'State',
      dataIndex: 'state',
      width: 110,
      ...sortable('state'),
      render: (value: string | null, record) => {
        const lines = runtimeInstallationLines(record.runtime_installations);
        const runtimeSummary = lines && lines.length > 0 ? lines.join(', ') : null;
        return (
          <Space orientation="vertical" size={2} style={{ width: '100%', minWidth: 0 }}>
            <Space size={4} wrap>
              <span style={{ fontSize: 'var(--type-compact)' }}>{value || 'registered'}</span>
              {record.cordoned ? (
                <Tooltip title="The Kubernetes node is unschedulable">
                  <span style={{ display: 'inline-flex' }}><StatusPill tone="warning">cordoned</StatusPill></span>
                </Tooltip>
              ) : null}
            </Space>
            {runtimeSummary ? (
              <Tooltip title={runtimeSummary}>
                <Text
                  type="secondary"
                  className="space-mono"
                  style={{
                    fontSize: 'var(--type-caption)',
                    display: 'block',
                    overflow: 'hidden',
                    textOverflow: 'ellipsis',
                    whiteSpace: 'nowrap',
                  }}
                >
                  {runtimeSummary}
                </Text>
              </Tooltip>
            ) : null}
          </Space>
        );
      },
    },
    ...(isDrainCandidatesMode ? [{
      title: 'Drainability',
      key: 'drainability',
      width: 180,
      render: (_: unknown, record: NodeRow) => renderDrainability(record),
    }] : []),
    {
      title: 'Sandboxes',
      width: 112,
      render: (_, record) => {
        if (record.role === 'cluster') return <Text type="secondary">-</Text>;
        const row = occupancy.get(record.id);
        const counts = row?.counted ?? null;
        const slots = record.network_slots;
        const slot = (value: number | null | undefined) => value ?? '-';
        const unhealthySlots = (slots?.degraded ?? 0) + (slots?.quarantined ?? 0);
        const slotLines = slots
          ? [
              `network slots leased: ${slot(slots.leased)} of ${slot(slots.total)} (max ${slot(slots.max_slots)})`,
              `ready ${slot(slots.ready)}, degraded ${slot(slots.degraded)}, quarantined ${slot(slots.quarantined)}`,
            ]
          : [];
        const slotWarning = unhealthySlots > 0
          ? <StatusPill tone="warning"><span className="space-tabular">{unhealthySlots} bad slots</span></StatusPill>
          : null;
        if (!counts) {
          const label = row?.unavailable
            ? <StatusPill tone="warning">unavailable</StatusPill>
            : occupancyPending.has(record.id)
              ? (
                <Text type="secondary" style={{ display: 'inline-flex', alignItems: 'center', gap: 4, fontSize: 'var(--type-caption)' }}>
                  <IconLoader2 size={13} stroke={1.75} /> counting
                </Text>
              )
              : <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>-</Text>;
          const lines = row?.unavailable
            ? ['the sandbox count for this node failed or timed out; it is retried with the next refresh', ...slotLines]
            : slotLines;
          if (lines.length === 0) return label;
          return (
            <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{lines.join('\n')}</span>}>
              <Space size={4} wrap>
                {label}
                {slotWarning}
              </Space>
            </Tooltip>
          );
        }
        const stale = !!row?.unavailable || nodeAgeReferenceMs - counts.atMs > 2 * OCCUPANCY_REFRESH_MS;
        return (
          <Tooltip
            title={
              <span style={{ whiteSpace: 'pre-line' }}>
                {[
                  `active sandboxes: ${counts.sandboxes_active}`,
                  `local snapshots: ${counts.sandboxes_local_snapshots ?? 'not computed'}`,
                  ...slotLines,
                  `counted ${formatUnixAge(Math.floor(counts.atMs / 1000), nodeAgeReferenceMs)}`,
                  stale ? (row?.unavailable ? 'the last count was unavailable; sandbox counts are stale' : 'sandbox counts are stale') : null,
                ].filter(Boolean).join('\n')}
              </span>
            }
          >
            <Space size={4} wrap>
              <Button type="link" size="small" className={`space-tabular ${styles.action}`} onClick={() => void loadNodeSandboxes(record)}>
                {counts.sandboxes_active} active
              </Button>
              {stale ? <StatusPill tone="neutral">stale</StatusPill> : null}
              {counts.sandboxes_local_snapshots ? (
                <Text type="secondary" className="space-tabular" style={{ fontSize: 'var(--type-caption)' }}>
                  {counts.sandboxes_local_snapshots} snaps
                </Text>
              ) : null}
              {slotWarning}
            </Space>
          </Tooltip>
        );
      },
    },
    {
      title: 'Liveness',
      width: 150,
      ...sortable('liveness'),
      render: (_, record) => renderNodeLiveness(record, nodeAgeReferenceMs),
    },
    {
      title: 'Drain',
      width: activePreviewAll ? 200 : 126,
      ...sortable('drain'),
      render: (_, record) => {
        const previewBadge = renderPreviewBadge(record);

        const v2 = isV2Drain(record) ? readDrain(record.drain) ?? undefined : undefined;
        if (!record.drain_phase) {
          const idleNode = v2
            ? <StatusPill tone="neutral">{compactDrainCell(v2, nodeAgeReferenceMs)}</StatusPill>
            : previewBadge ? null : <Text type="secondary">-</Text>;
          return (
            <Space orientation="vertical" size={2} style={{ width: '100%' }}>
              {idleNode}
              {previewBadge}
            </Space>
          );
        }
        const phase = record.drain_phase;
        const otherEngine = unknownEngine(record);
        if (otherEngine) {
          return (
            <Space orientation="vertical" size={2} style={{ width: '100%' }}>
              <StatusPill tone={drainPhaseTone(phase)}>{`${phase} · ${otherEngine}`}</StatusPill>
              {previewBadge}
            </Space>
          );
        }
        if (isV2Drain(record)) {
          const elapsedV2 = record.drain_started_at ? formatIsoAge(record.drain_started_at, nodeAgeReferenceMs) : null;
          const tooltipV2 = [
            'v2: the node drains itself; running sandboxes keep running until the deadline',
            v2?.deadline ? `deadline: ${new Date(v2.deadline).toLocaleString()}` : null,
            record.drain_last_error ? `error: ${record.drain_last_error}` : null,
            record.drain_started_at ? `started: ${new Date(record.drain_started_at).toLocaleString()}` : null,
          ]
            .filter(Boolean)
            .join('\n');
          return (
            <Space orientation="vertical" size={2} style={{ width: '100%' }}>
              <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{tooltipV2}</span>}>
                <Space orientation="vertical" size={2} style={{ width: '100%' }}>
                  <StatusPill tone={drainPhaseTone(phase)}>
                    {phase} · v2
                  </StatusPill>
                  {elapsedV2 ? <Text type="secondary" className="space-tabular" style={{ fontSize: 'var(--type-caption)' }}>{elapsedV2}</Text> : null}
                  {v2 ? <Text className="space-tabular" style={{ fontSize: 'var(--type-caption)' }}>{compactDrainCell(v2, nodeAgeReferenceMs)}</Text> : null}
                </Space>
              </Tooltip>
              {previewBadge}
            </Space>
          );
        }
        const elapsed = record.drain_started_at
          ? formatIsoAge(record.drain_started_at, nodeAgeReferenceMs)
          : null;
        const mode: DrainMode = record.drain_mode ?? 'gentle';
        const tooltip = [
          mode === 'gentle'
            ? 'gentle: waiting for resident sandboxes to leave on their own'
            : 'forced: evacuating resident sandboxes now',
          record.drain_last_error ? `error: ${record.drain_last_error}` : null,
          record.drain_started_at
            ? `started: ${new Date(record.drain_started_at).toLocaleString()}`
            : null,
          `active sandboxes: ${occupancyText(record, 'sandboxes_active')}`,
          `local snapshots: ${occupancyText(record, 'sandboxes_local_snapshots')}`,
        ]
          .filter(Boolean)
          .join('\n');
        return (
          <Space orientation="vertical" size={2} style={{ width: '100%' }}>
            <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{tooltip}</span>}>
              <span style={{ display: 'flex', flexDirection: 'column', alignItems: 'flex-start', gap: 2 }}>
                <StatusPill tone={drainPhaseTone(phase)}>{phase}</StatusPill>
                <Text type="secondary" className="space-tabular" style={{ fontSize: 'var(--type-caption)' }}>
                  {elapsed ? `${mode} · ${elapsed}` : mode}
                </Text>
              </span>
            </Tooltip>
            {previewBadge}
          </Space>
        );
      },
    },
    ...(!isDrainCandidatesMode ? [{
      title: 'Reconciler',
      width: 112,
      render: (_: unknown, record: NodeRow) => renderReconciler(record, nodeAgeReferenceMs),
    }] : []),
    {
      title: <span style={{ whiteSpace: 'nowrap' }}>Actions</span>,
      width: 132,
      fixed: 'right',
      onHeaderCell: () => ({ style: { whiteSpace: 'nowrap' } }),
      render: (_, record) => rowActions(record),
    },
  ];

  const triageTabs: { key: NodeTriageTab; label: string; count?: number }[] = [
    { key: 'all', label: 'All', count: fleetCounts.total },
    { key: 'ready', label: 'Ready', count: fleetCounts.ready },
    { key: 'draining', label: 'Draining & cordoned', count: fleetCounts.draining },
    { key: 'stale', label: 'Stale', count: fleetCounts.stale },
    {
      key: 'drain_candidates',
      label: 'Drain candidates',
      count: drainCandidates?.length,
    },
  ];

  const hasFilters = triageTab !== 'all' || (!isDrainCandidatesMode && roleFilter !== 'all') || heartbeatFilter !== 'all' || Boolean(normalizedQuery);
  const previewButtonLabel = pageWorkers.length > 0
    ? `Preview drain v2 (${pageWorkers.length} on page)`
    : 'Preview drain v2';

  return (
    <div className="compact-table">
      <PageHeader
        title="Nodes"
        subtitle="Monitor worker health, slot occupancy, holds, and safe v2 drains"
        actions={(
          <>
            <Tooltip title={`${PREVIEW_TOOLTIP} Scoped to the current page (${tablePage.pageSize} workers max).`}>
              <Button
                icon={<IconEye size={16} stroke={1.75} />}
                loading={activePreviewAll?.running}
                disabled={pageWorkers.length === 0}
                onClick={startPreviewAll}
              >
                {previewButtonLabel}
              </Button>
            </Tooltip>
            {substrate === 'space' ? (
              <Button
                type="primary"
                icon={<IconPlus size={16} stroke={1.75} />}
                onClick={() => setRegisterModalOpen(true)}
              >
                Register direct node
              </Button>
            ) : null}
            <Tooltip title={isDrainCandidatesMode ? 'Refresh drain candidates' : 'Refresh nodes'}>
              <Button
                shape="circle"
                icon={<IconRefresh size={16} stroke={1.75} />}
                loading={isDrainCandidatesMode ? (refreshingDrainCandidates || loadingDrainCandidates) : (refreshingNodeStatus || loadingNodes)}
                disabled={refreshCooldown}
                aria-label={isDrainCandidatesMode ? 'Refresh drain candidates' : 'Refresh nodes'}
                onClick={() => {
                  if (refreshCooldownRef.current) return;
                  startRefreshCooldown();
                  void refreshNodeStatus(true);
                }}
              />
            </Tooltip>
          </>
        )}
      />

      {nodesError ? (
        <Alert
          type={nodesLoaded ? 'warning' : 'error'}
          showIcon
          style={{ marginBottom: 12 }}
          title={nodesLoaded ? 'Fleet metrics and node rows may be stale' : 'Fleet inventory unavailable'}
          description={nodesLoaded ? `Last refresh failed: ${nodesError}` : nodesError}
          action={(
            <Button
              size="small"
              loading={loadingNodes}
              onClick={() => {
                void loadNodes({ showLoading: !nodesLoaded })
                  .then((outcome) => {
                    if (outcome === 'ok') markViewRefreshed(nodeRefreshKey);
                  })
                  .catch(() => {});
              }}
            >
              Retry
            </Button>
          )}
        />
      ) : null}

      <div className="space-metric-strip">
        <MetricCard
          label="Workers ready"
          value={
            !nodesLoaded
              ? (nodesError ? 'Unavailable' : '—')
              : `${fleetCounts.workersReady} / ${fleetCounts.workers}`
          }
          tone={
            !nodesLoaded
              ? (nodesError ? 'negative' : 'neutral')
              : nodesError
                ? 'warning'
                : fleetCounts.workers > 0 && fleetCounts.workersReady === fleetCounts.workers
                  ? 'positive'
                  : 'neutral'
          }
          meta={
            !nodesLoaded
              ? (nodesError ? 'Fleet read failed' : 'Loading fleet inventory…')
              : `${fleetCounts.roleSummary}${nodesError ? ' · Stale' : ''}`
          }
          icon={<IconCircleCheck size={16} stroke={1.75} />}
          onClick={() => {
            setTriageTab('ready');
            setRoleFilter('worker');
            setHeartbeatFilter('all');
            setSearchQuery('');
            setTablePage((current) => ({ ...current, current: 1 }));
          }}
        />
        <MetricCard
          label="Draining & cordoned"
          value={!nodesLoaded ? (nodesError ? 'Unavailable' : '—') : fleetCounts.draining}
          tone={
            !nodesLoaded
              ? (nodesError ? 'negative' : 'neutral')
              : fleetCounts.draining > 0 || nodesError
                ? 'warning'
                : 'neutral'
          }
          meta={
            !nodesLoaded
              ? (nodesError ? 'Fleet read failed' : 'Loading fleet inventory…')
              : `${fleetCounts.draining > 0 ? 'Cordoned or active drain' : 'No active drains'}${nodesError ? ' · Stale' : ''}`
          }
          icon={<IconServer size={16} stroke={1.75} />}
          onClick={() => {
            setTriageTab('draining');
            setRoleFilter('all');
            setHeartbeatFilter('all');
            setSearchQuery('');
            setTablePage((current) => ({ ...current, current: 1 }));
          }}
        />
        <MetricCard
          label="Stale / unreachable"
          value={!nodesLoaded ? (nodesError ? 'Unavailable' : '—') : fleetCounts.stale}
          tone={
            !nodesLoaded
              ? (nodesError ? 'negative' : 'neutral')
              : fleetCounts.stale > 0
                ? 'negative'
                : nodesError
                  ? 'warning'
                  : 'neutral'
          }
          meta={
            !nodesLoaded
              ? (nodesError ? 'Fleet read failed' : 'Loading fleet inventory…')
              : `${fleetCounts.stale > 0 ? 'Silent or unreachable nodes' : 'All heartbeats fresh'}${nodesError ? ' · Stale' : ''}`
          }
          icon={<IconActivityHeartbeat size={16} stroke={1.75} />}
          onClick={() => {
            setTriageTab('stale');
            setRoleFilter('all');
            setHeartbeatFilter('all');
            setSearchQuery('');
            setTablePage((current) => ({ ...current, current: 1 }));
          }}
        />
        <MetricCard
          label="Unhealthy network slots"
          value={!nodesLoaded ? (nodesError ? 'Unavailable' : '—') : fleetCounts.unhealthySlots}
          tone={
            !nodesLoaded
              ? (nodesError ? 'negative' : 'neutral')
              : fleetCounts.unhealthySlots > 0 || nodesError
                ? 'warning'
                : 'positive'
          }
          meta={
            !nodesLoaded
              ? (nodesError ? 'Fleet read failed' : 'Loading fleet inventory…')
              : `${
                fleetCounts.unhealthySlots > 0
                  ? `${fleetCounts.quarantinedSlots} quarantined · ${fleetCounts.degradedSlots} degraded (${fleetCounts.nodesWithUnhealthySlots} nodes)`
                  : '0 quarantined · 0 degraded'
              }${nodesError ? ' · Stale' : ''}`
          }
          icon={<IconAlertTriangle size={16} stroke={1.75} />}
        />
      </div>

      {activePreviewAll ? (
        <div style={{ marginBottom: 14 }}>
          <DrainPreviewAll
            total={activePreviewAll.total}
            checked={readinessRows.length}
            running={activePreviewAll.running}
            onCancel={stopPreviewAll}
          />
        </div>
      ) : null}

      <div className="space-triage-tabs" role="group" aria-label="Node status triage">
        {triageTabs.map((item) => (
          <button
            key={item.key}
            type="button"
            aria-pressed={triageTab === item.key}
            className="space-triage-pill"
            data-active={triageTab === item.key ? 'true' : 'false'}
            onClick={() => {
              setTriageTab(item.key);
              setTablePage((prev) => ({ ...prev, current: 1 }));
            }}
          >
            <span>{item.label}</span>
            {item.count !== undefined && (nodesLoaded || item.key === 'drain_candidates') ? <span className="space-triage-count">{item.count}</span> : null}
          </button>
        ))}
      </div>

      {isDrainCandidatesMode ? (
        drainCandidatesError ? (
          <Alert
            type="error"
            showIcon
            style={{ marginBottom: 12 }}
            title={`Could not load drain candidates: ${drainCandidatesError}`}
            description={drainCandidates ? 'Showing previously loaded drain candidates.' : undefined}
            action={(
              <Button
                size="small"
                loading={loadingDrainCandidates}
                onClick={() => void loadDrainCandidates({ showLoading: drainCandidates === null })}
              >
                Retry
              </Button>
            )}
          />
        ) : (
          <Alert
            type={drainabilityFallback ? 'warning' : 'info'}
            showIcon
            style={{ marginBottom: 12 }}
            title={
              drainabilityFallback
                ? 'Drainability ranking is not reported by this server; showing workers from standard node list.'
                : sort
                  ? `Sorted by ${sort.key} (${sort.order === 'ascend' ? 'ascending' : 'descending'}) — replacing server drainability rank.`
                  : `Workers ranked by drainability (long-runner threshold: ${DRAINABILITY_LONG_RUNNER_HOURS}h): fresh heartbeats first, then fewest long runners, live residents, drain blockers, and terminate blockers.`
            }
            action={
              !drainabilityFallback && sort ? (
                <Button size="small" onClick={() => setSort(null)}>
                  Use server rank
                </Button>
              ) : undefined
            }
          />
        )
      ) : null}

      <div className="space-filter-bar">
        <Input
          allowClear
          value={searchQuery}
          onChange={(event) => {
            setTablePage((prev) => ({ ...prev, current: 1 }));
            setSearchQuery(event.target.value);
          }}
          prefix={<IconSearch size={15} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} />}
          placeholder="Search name, address, instance, or ID"
          aria-label="Search nodes"
          style={{ width: 280, maxWidth: '100%', minWidth: 0 }}
        />
        {!isDrainCandidatesMode ? (
          <Select
            value={roleFilter}
            onChange={(value) => {
              setTablePage((prev) => ({ ...prev, current: 1 }));
              setRoleFilter(value);
            }}
            style={{ width: 140, maxWidth: '100%', minWidth: 0 }}
            aria-label="Role filter"
            options={[{ label: 'All roles', value: 'all' }, ...roleOptions]}
          />
        ) : null}
        <Select
          aria-label="Heartbeat"
          value={heartbeatFilter}
          onChange={(value) => {
            setTablePage((prev) => ({ ...prev, current: 1 }));
            setHeartbeatFilter(value);
          }}
          style={{ width: 175, maxWidth: '100%', minWidth: 0 }}
          options={[
            { label: 'Any heartbeat', value: 'all' },
            { label: 'Stale or no heartbeat', value: 'stale' },
            { label: 'Fresh heartbeat', value: 'fresh' },
          ]}
        />
        {hasFilters ? (
          <>
            <Button
              size="small"
              onClick={() => {
                setTriageTab('all');
                setRoleFilter('all');
                setHeartbeatFilter('all');
                setSearchQuery('');
                setTablePage((prev) => ({ ...prev, current: 1 }));
              }}
            >
              Clear filters
            </Button>
            <Text type="secondary" className="space-tabular" style={{ marginLeft: 'auto', fontSize: 'var(--type-compact)' }}>
              {sourceLoaded ? `${visibleNodes.length} of ${activeSourceNodes.length} nodes` : null}
            </Text>
          </>
        ) : (
          <Text type="secondary" className="space-tabular" style={{ marginLeft: 'auto', fontSize: 'var(--type-compact)' }}>
            {sourceLoaded ? `${activeSourceNodes.length} nodes` : null}
          </Text>
        )}
      </div>

      <SectionPanel noPadding>
        <div className="space-desktop-only">
          <Table
            className="compact-table space-pinned-inventory"
            columns={nodeColumns}
            dataSource={sortedNodes}
            rowKey="id"
            loading={isDrainCandidatesMode ? loadingDrainCandidates : loadingNodes}
            size="small"
            tableLayout="fixed"
            scroll={{ x: 994 }}
            pagination={{ ...tablePagination('nodes', NODES_PAGE_SIZE), current: tableCurrent, pageSize: tablePage.pageSize }}
            locale={
              isDrainCandidatesMode && drainCandidatesError && drainCandidates === null
                ? { emptyText: 'Could not load drain candidates' }
                : !isDrainCandidatesMode && !nodesLoaded && nodesError
                  ? { emptyText: 'Fleet inventory unavailable — retry to load nodes' }
                  : undefined
            }
            onChange={(pagination, _filters, sorter, { action }) => {
              if (action === 'sort') onSortChange(sorter);
              setTablePage((prev) => nextTablePage(prev, action, pagination));
            }}
          />
        </div>

        <div className="space-mobile-only">
          <div className="space-mobile-list">
            {sortedNodes.length === 0 ? (
              <div style={{ padding: '24px 16px', textAlign: 'center', color: 'var(--fg-secondary)', fontSize: 'var(--type-compact)' }}>
                {(isDrainCandidatesMode ? loadingDrainCandidates : loadingNodes)
                  ? 'Loading nodes...'
                  : isDrainCandidatesMode && drainCandidatesError && drainCandidates === null
                    ? 'Could not load drain candidates'
                    : !isDrainCandidatesMode && !nodesLoaded && nodesError
                      ? 'Fleet inventory unavailable — retry to load nodes'
                      : 'No nodes found'}
              </div>
            ) : (
              pageNodes.map((record) => {
                const runtimeLines = runtimeInstallationLines(record.runtime_installations);
                const occRow = occupancy.get(record.id);
                const counts = occRow?.counted ?? null;
                const previewBadge = renderPreviewBadge(record);
                const stateLabel = record.state || 'registered';
                const stateTone: SemanticTone =
                  stateLabel === 'ready' || stateLabel === 'online'
                    ? 'positive'
                    : stateLabel === 'draining'
                      ? 'warning'
                      : stateLabel === 'offline' || stateLabel === 'failed'
                        ? 'negative'
                        : 'neutral';
                return (
                  <div key={record.id} className="space-mobile-row">
                    <div className="space-mobile-row-head">
                      <Link
                        href={`/dashboard/nodes/${record.id}`}
                        className={styles.target}
                        style={{
                          fontWeight: 500,
                          overflowWrap: 'anywhere',
                          fontSize: 'var(--type-body)',
                          lineHeight: 1.35,
                        }}
                      >
                        {record.name || record.id.slice(0, 8)}
                      </Link>
                      <div
                        style={{
                          display: 'flex',
                          alignItems: 'center',
                          gap: 4,
                          flexWrap: 'wrap',
                          justifyContent: 'flex-end',
                          flexShrink: 0,
                        }}
                      >
                        <StatusPill tone={stateTone}>{stateLabel}</StatusPill>
                        {record.role !== 'cluster' ? renderNodeLiveness(record, nodeAgeReferenceMs) : null}
                        {record.cordoned ? <StatusPill tone="warning">cordoned</StatusPill> : null}
                      </div>
                    </div>

                    <div className="space-mobile-row-meta">
                      <StatusPill tone={roleTone(record.role)}>{record.role}</StatusPill>
                      <StatusPill tone={managedByTone(record.managed_by)}>{record.managed_by}</StatusPill>
                      {record.node_group_id ? (
                        <span className="space-mono" style={{ overflowWrap: 'anywhere' }}>
                          {record.node_group_id}
                        </span>
                      ) : null}
                      {record.address ? (
                        <span className="space-mono space-tabular" style={{ overflowWrap: 'anywhere' }}>{record.address}</span>
                      ) : null}
                    </div>
                    <div className="space-mobile-row-meta">
                      {rowActions(record)}
                    </div>

                    <div className="space-mobile-row-meta">
                      {runtimeLines && runtimeLines.length > 0 ? (
                        <span className="space-mono" style={{ overflowWrap: 'anywhere' }}>
                          {runtimeLines.join(', ')}
                        </span>
                      ) : null}
                      {record.role !== 'cluster' ? (
                        counts ? (
                          (() => {
                            const mobileOccStale =
                              !!occRow?.unavailable || nodeAgeReferenceMs - counts.atMs > 2 * OCCUPANCY_REFRESH_MS;
                            return (
                              <>
                                <Button
                                  type="link"
                                  size="small"
                                  className={`space-tabular ${styles.action}`}
                                  onClick={() => void loadNodeSandboxes(record)}
                                >
                                  {counts.sandboxes_active} active
                                </Button>
                                {mobileOccStale ? <StatusPill tone="neutral">stale</StatusPill> : null}
                                <span className="space-tabular">
                                  {counts.sandboxes_local_snapshots ?? 0} local snaps
                                </span>
                              </>
                            );
                          })()
                        ) : occRow?.unavailable ? (
                          <span>occupancy unavailable</span>
                        ) : occupancyPending.has(record.id) ? (
                          <span>counting sandboxes</span>
                        ) : record.sandboxes_active !== null && record.sandboxes_active !== undefined ? (
                          <>
                            <span className="space-tabular">{record.sandboxes_active} active</span>
                            {record.sandboxes_local_snapshots !== null && record.sandboxes_local_snapshots !== undefined ? (
                              <span className="space-tabular">{record.sandboxes_local_snapshots} local snaps</span>
                            ) : null}
                          </>
                        ) : null
                      ) : null}
                    </div>

                    {record.drain_phase ? (
                      <div className="space-mobile-row-meta">
                        <Link className={styles.target} href={`/dashboard/nodes/${record.id}?tab=drain`}>
                          {record.drain_phase} · {isV2Drain(record) ? 'v2' : unknownEngine(record) ?? record.drain_mode ?? 'gentle'}
                        </Link>
                      </div>
                    ) : null}
                    {isDrainCandidatesMode ? (
                      <div className="space-mobile-row-meta">{renderDrainability(record)}</div>
                    ) : null}

                    {previewBadge ? (
                      <div className="space-mobile-row-meta">{previewBadge}</div>
                    ) : null}
                  </div>
                );
              })
            )}
          </div>
          {sortedNodes.length > tablePage.pageSize ? (
            <div style={{ display: 'flex', justifyContent: 'center', padding: '12px 0' }}>
              <Pagination
                simple
                size="small"
                current={tableCurrent}
                pageSize={tablePage.pageSize}
                total={sortedNodes.length}
                onChange={(nextPage, nextSize) => setTablePage({ current: nextPage, pageSize: nextSize })}
              />
            </div>
          ) : null}
        </div>
      </SectionPanel>

      <Drawer
        title={<span style={{ overflowWrap: 'anywhere' }}>Sandboxes on {selectedNode?.name || selectedNode?.id || 'node'}</span>}
        open={selectedNode !== null}
        size={760}
        footer={!sandboxError ? (
          <Space wrap>
            <Button disabled={loadingSandboxes} onClick={() => selectedNode && void loadNodeSandboxes(selectedNode)}>
              First page
            </Button>
            <Button
              disabled={loadingSandboxes || !sandboxPage?.next_after}
              onClick={() => selectedNode && sandboxPage?.next_after && void loadNodeSandboxes(selectedNode, sandboxPage.next_after)}
            >
              Next 100
            </Button>
          </Space>
        ) : null}
        onClose={() => { ++sandboxRequest.current; setSelectedNode(null); }}
      >
        <p style={{ marginTop: 0, color: 'var(--fg-secondary)' }}>
          Active and target placements recorded for this node. Open a sandbox for runtime details.
        </p>
        {sandboxError && (
          <Alert
            type="error"
            title={sandboxError}
            style={{ marginBottom: 12 }}
            action={<Button onClick={() => selectedNode && void loadNodeSandboxes(selectedNode)}>Retry</Button>}
          />
        )}
        {!sandboxError && <Table
          className="compact-table space-stacked-table"
          rowKey="id"
          loading={loadingSandboxes}
          locale={{ emptyText: loadingSandboxes ? 'Loading sandboxes…' : 'No sandboxes found' }}
          dataSource={sandboxPage?.sandboxes ?? []}
          size="small"
          pagination={false}
          columns={stackColumns<NodeSandboxPage['sandboxes'][number]>([
            {
              title: 'Sandbox',
              dataIndex: 'id',
              render: (id: string) => (
                <Link className={styles.target} href={`/dashboard/sandboxes/${publicSandboxIdFromAny(id)}`} title={publicSandboxIdFromAny(id)}>
                  <code className="space-desktop-only" style={{ overflowWrap: 'anywhere' }}>{publicSandboxIdFromAny(id)}</code>
                  <code className="space-mobile-only">{sandboxLabelOrId(id)}</code>
                </Link>
              ),
            },
            {
              title: 'Lifecycle',
              dataIndex: 'lifecycle',
              width: 126,
              render: (v: string) => <StatusPill tone="neutral">{v}</StatusPill>,
            },
            {
              title: 'Placement',
              width: 108,
              render: (_, row) => [
                row.active_node_id === selectedNode?.id ? 'active' : '',
                row.target_node_id === selectedNode?.id ? 'target' : '',
              ].filter(Boolean).join(', '),
            },
          ])}
        />}
      </Drawer>

      {substrate === 'space' ? (
        <Modal
          title="Register direct node"
          open={registerModalOpen}
          onCancel={() => setRegisterModalOpen(false)}
          onOk={() => form.submit()}
          okText="Register"
          confirmLoading={registeringNode}
          width={520}
        >
          <Form
            form={form}
            layout="vertical"
            onFinish={handleCreate}
            initialValues={{ role: 'worker', verify: true }}
            style={{ marginTop: 12 }}
          >
            <Form.Item name="name" label="Name">
              <Input placeholder="worker-a" />
            </Form.Item>
            <Form.Item name="role" label="Role" rules={[{ required: true }]}>
              <Select options={roleOptions} />
            </Form.Item>
            <Form.Item
              name="node_api_endpoint"
              label="Node API endpoint"
              rules={[{ required: true, message: 'Endpoint required' }]}
            >
              <Input placeholder={endpointPlaceholder} />
            </Form.Item>
            <Form.Item name="address" label="Address">
              <Input placeholder="10.0.0.12" />
            </Form.Item>
            <Form.Item name="verify" valuePropName="checked" style={{ marginBottom: 0 }}>
              <Checkbox>Verify NodeInfo</Checkbox>
            </Form.Item>
          </Form>
        </Modal>
      ) : null}

      <Modal
        open={previewDetails !== null}
        title={previewDetails?.name}
        width={900}
        footer={null}
        onCancel={() => setPreviewDetails(null)}
      >
        {previewDetails ? (
          <DrainPreviewPanel
            preview={null}
            failure={previewDetails.row.failure}
            failureReadiness={previewDetails.row.readiness}
            loading={false}
          />
        ) : null}
      </Modal>

      <TypedConfirmModal
        open={typedAction !== null}
        title={typedAction ? `${typedAction.item.label} node ${typedAction.node.name ? typedAction.node.name + ' · ' : ''}${typedAction.node.id}?` : ''}
        explanation={typedAction?.item.confirm ?? ''}
        phrase={typedAction ? confirmationPhrase(typedAction.node) : ''}
        okText={typedAction?.item.label ?? 'OK'}
        onCancel={() => setTypedAction(null)}
        onConfirm={async () => {
          if (!typedAction) return;
          const seen = (n: Pick<NodeView, 'drain_engine' | 'drain_phase' | 'drain'>) => drainSeen({
            drain_engine: n.drain_engine,
            drain_phase: n.drain_phase,
            drain: isV2Drain(n) ? readDrain(n.drain) : null,
          });
          const before = seen(typedAction.node);
          const requiresCheck =
            typedAction.item.hold !== undefined
            || isV2DrainBody(typedAction.item.body)
            || before.engine === 'v2';
          const outcome = await verifyDrainBeforeConfirm({
            requiresCheck,
            fetchFresh: () => withTimeout(OCCUPANCY_READ_TIMEOUT_MS, (signal) => (
              adminApi.get<AdminNodeResponse>(`/v1/nodes/${typedAction.node.id}?include_occupancy=false`, { signal })
            )),
            hasChanged: (fresh) => closesOnDrainChange(typedAction.item, before, seen(fresh)),
          });
          if (outcome === 'unavailable') {
            message.error('Could not verify the current node drain state; reopen the dialog and retry.');
            setTypedAction(null);
            return;
          }
          if (outcome === 'changed') {
            message.warning(DRAIN_CHANGED);
            setTypedAction(null);
            void refreshActiveNodes({ showLoading: false, suppressError: true }).catch(() => {});
            return;
          }
          await handleTypedAction(typedAction.node, typedAction.item);
          setTypedAction(null);
        }}
      />
    </div>
  );
}

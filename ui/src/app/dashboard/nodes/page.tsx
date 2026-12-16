import { type ReactNode, useEffect, useRef, useState } from 'react';
import { Link } from 'wouter';
import { adminApi } from '@/lib/api';
import { nodeActions, type NodeAction } from '@/lib/node-actions';
import {
  confirmationPhrase,
  formatDuration,
  heartbeat as nodeHeartbeat,
  liveness as nodeLiveness,
  STALE_CRITICAL_MS,
  STALE_SERIOUS_MS,
  terminateRefusal,
  type StaleLevel,
} from '@/lib/node-drain';
import { isNodeSortKey, NODE_SORT_KEYS, sortNodes, type NodeSortFacts, type NodeSortKey, type NodeSortOrder } from '@/lib/node-sort';
import { listedNodes, listedWorkers, shownName, type HeartbeatFilter } from '@/lib/node-filter';
import { TypedConfirmModal } from '@/components/typed-confirm-modal';
import { DrainPreviewAll, DrainPreviewPanel, ReadinessBadge } from '@/components/drain-preview';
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
import { publicSandboxIdFromAny } from '@/lib/sandbox-id';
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
  Button,
  Drawer,
  Card,
  Checkbox,
  Form,
  Input,
  Modal,
  Popconfirm,
  Select,
  Space,
  Table,
  Tag,
  Typography,
  App,
  Tooltip,
} from 'antd';
import {
  ArrowDownOutlined, ArrowUpOutlined,
  DeleteOutlined, EyeOutlined, LoadingOutlined, PauseCircleOutlined, PlayCircleOutlined, PlusOutlined, PoweroffOutlined, ReloadOutlined, SearchOutlined, SyncOutlined, ThunderboltOutlined,
} from '@ant-design/icons';
import { differingNodeFacts, runtimeInstallationLines } from '@/lib/node-state';
import type { ColumnsType } from 'antd/es/table';
import type { SorterResult } from 'antd/es/table/interface';

const { Title, Text } = Typography;

const sortLabels: Record<NodeSortKey, string> = {
  name: 'Name', role: 'Role', substrate: 'Substrate', state: 'State',
  liveness: 'Liveness', drain: 'Drain', instance_id: 'Instance ID',
};
const sortOptions = [
  { label: 'API order', value: 'api' },
  ...NODE_SORT_KEYS.map((key) => ({ label: sortLabels[key], value: key })),
];

const roleOptions = [
  { label: 'Worker', value: 'worker' },
  { label: 'Builder', value: 'builder' },
  { label: 'Cluster', value: 'cluster' },
];

interface NodeSandboxPage {
  sandboxes: { id: string; lifecycle: string; active_node_id: string | null; target_node_id: string | null }[];
  next_after: string | null;
}

const NODE_STATUS_REFRESH_KEY_PREFIX = 'dashboard:nodes:status';
const OCCUPANCY_REFRESH_MS = 30_000;
const NODES_PAGE_SIZE = 25;
const RECONCILER_STALE_GRACE_SECS = 30;
const REFRESH_CLICK_COOLDOWN_MS = 3000;
const TEXT_FILTER_PAUSE_MS = 250;

const GONE_REASON = 'Kubernetes Node not found';
const GONE_HINT = "The API's Kubernetes Node cache has no Node by this name and the node is not reporting. It stays hidden unless a drain is recorded, but sandboxes can still name it.";

function drainPhaseColor(phase: string) {
  switch (phase) {
    case 'draining':
      return 'orange';
    case 'drained':
      return 'blue';
    case 'terminating':
      return 'red';
    default:
      return 'default';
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

function mergeNodesMonotonic(previous: NodeView[], next: NodeView[]) {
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

// A stale or unreachable node's tag by how long the node has been silent.
const STALE_COLOR: Record<StaleLevel, string> = { minor: 'gold', serious: 'orange', critical: 'red' };

function renderNodeLiveness(node: NodeView, nowMs: number) {
  if (node.role === 'cluster') {
    return <Text type="secondary">—</Text>;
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
    // The timestamp the state is measured from.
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
    `ready slots: ${scheduling?.network_slots_ready ?? '—'}`,
    `leased slots: ${scheduling?.network_slots_leased ?? '—'}`,
    `max slots: ${scheduling?.network_pool_max_slots ?? '—'}`,
    `stale and unreachable show gold, orange after ${STALE_SERIOUS_MS / 60_000} minutes of silence, red after ${STALE_CRITICAL_MS / 3_600_000} hour`,
  ]
    .filter(Boolean)
    .join('\n');
  const levelStyle = (level: StaleLevel) => (level === 'critical' ? { fontWeight: 600 } : undefined);
  const tag = live.state === 'live'
    ? <Tag color="green">live · {formatDuration(Math.max(0, nowMs - live.observedAtMs))} ago</Tag>
    : live.state === 'unreachable'
      ? (
        <Tag color={STALE_COLOR[live.level]} style={levelStyle(live.level)}>
          unreachable for at least {formatDuration(live.atLeastMs)}
        </Tag>
      )
      : live.state === 'stale'
        ? (
          <Tag color={STALE_COLOR[live.level]} style={levelStyle(live.level)}>
            no heartbeat for {formatDuration(live.silentMs)}
          </Tag>
        )
        : <Tag>never reported</Tag>;
  return (
    <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{tooltip}</span>}>
      {tag}
    </Tooltip>
  );
}

function renderReconciler(node: NodeView, nowMs: number) {
  if (node.role === 'cluster') {
    return <Text type="secondary">—</Text>;
  }
  const renderCell = (primary: ReactNode) => {
    const trigger = node.reconcile_trigger;
    const reasons = triggerReasons(node);
    if (node.read_state_error) {
      return (
        <Space size={4} wrap>
          {primary}
          <Tooltip title={`could not read the reconcile trigger: ${node.read_state_error}`}>
            <Tag>trigger unknown</Tag>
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
          <Tag color={failed ? 'red' : 'blue'}>queued {reasons.length || 1}</Tag>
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
        <Tag color="red">{formatIsoAge(node.status.observed_at, nowMs)}</Tag>
      </Tooltip>,
    );
  }
  const nodeCtl = node.status.health.node_ctl;
  if (!nodeCtl || !nodeCtl.reachable) {
    return renderCell(
      <Tooltip title={nodeCtl?.error || 'node-ctl status is not available'}>
        <Tag color="red">{formatIsoAge(node.status.observed_at, nowMs)}</Tag>
      </Tooltip>,
    );
  }
  const status =
    nodeCtl.reconciliations.find((entry) => entry.name === 'network-policies') ||
    nodeCtl.reconciliations[0];
  if (!status) {
    return renderCell(<Text type="secondary">never</Text>);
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
  const age = eventAt ? formatUnixAge(eventAt, nowMs) : 'never';

  return renderCell(
    <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{tooltip}</span>}>
      {failed || stale ? <Tag color="red">{failed ? 'failed' : 'stale'} · {age}</Tag> : <Text type="secondary">{age}</Text>}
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

  const [nodes, setNodes] = useState<NodeView[]>([]);
  // Each counted row's last count, by node ID, and the rows whose count is in
  // flight. An explicit fill aborts the one before it, whose rows then settle
  // into nothing; the periodic tick skips while a fill is running.
  const [occupancy, setOccupancy] = useState<Map<string, RowOccupancy>>(() => new Map());
  const [occupancyPending, setOccupancyPending] = useState<Set<string>>(() => new Set());
  const [occupancyFill] = useState(occupancyFills);
  // The rows a fill counts: the table's current page in display order, set
  // when those rows or their order change.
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
  // Applied to the loaded rows; cluster nodes have no heartbeat and are left
  // out of either filter.
  const [heartbeatFilter, setHeartbeatFilter] = useState<HeartbeatFilter>('all');
  const [focus, setFocus] = useState<'all' | 'draining' | 'cordoned'>('all');
  const [showGone, setShowGone] = useState(false);
  const firstPage = () => setTablePage((prev) => ({ ...prev, current: 1 }));
  const selectFleet = (choice: 'all' | 'stale' | 'draining' | 'cordoned') => {
    setTextInput('');
    setTextFilter('');
    setShowGone(false);
    setHeartbeatFilter(choice === 'stale' ? 'stale' : 'all');
    setFocus(choice === 'stale' ? 'all' : choice);
    firstPage();
  };
  // The filter box's text, and the text the loaded rows are filtered by: the
  // box's, trimmed, once typing has paused for TEXT_FILTER_PAUSE_MS, so the
  // page's sandbox counts restart at most once per pause rather than on
  // every keystroke. A new text takes the table to its first page.
  const [textInput, setTextInput] = useState('');
  const [textFilter, setTextFilter] = useState('');
  useEffect(() => {
    const wanted = textInput.trim();
    if (wanted === textFilter) return;
    const timer = setTimeout(() => {
      setTextFilter(wanted);
      setTablePage((prev) => ({ ...prev, current: 1 }));
    }, TEXT_FILTER_PAUSE_MS);
    return () => clearTimeout(timer);
  }, [textInput, textFilter]);
  // The selector and the sortable headers share one order. Null keeps API order.
  const [sort, setSort] = useState<{ key: NodeSortKey; order: NodeSortOrder } | null>(null);
  const descending = sort?.order === 'descend';
  // A forced drain or terminate waiting on its typed confirmation.
  const [typedAction, setTypedAction] = useState<{ node: NodeView; item: NodeAction } | null>(null);
  const [nodeAgeReferenceMs, setNodeAgeReferenceMs] = useState(() => Date.now());
  // The last readiness check: its rows in the order of the
  // nodes it previewed, filled in as each answers.
  const [previewAll, setPreviewAll] = useState<{ total: number; rows: (PreviewRow | undefined)[]; running: boolean } | null>(null);
  const [previewDetails, setPreviewDetails] = useState<{ name: string; row: PreviewRow } | null>(null);
  const previewAllAbort = useRef<AbortController | null>(null);
  // Opens the fills before the targets effect below starts the first one, and
  // closes them on unmount, so a Refresh or node action that finishes later
  // starts no fill. StrictMode's setup, cleanup, setup ends open.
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

  const nodeRefreshKey = `${NODE_STATUS_REFRESH_KEY_PREFIX}:${roleFilter}`;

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

  // Node reads are metadata-only. Occupancy (per-node sandbox and snapshot
  // counts) runs a counting query, so it is a separate best-effort read of
  // each row on the table's current page (`fillOccupancy`): when the page
  // changes, on Refresh, after a node action, when a list refresh changes which
  // rows are on the page, and every OCCUPANCY_REFRESH_MS unless the last fill
  // is still running.
  const fetchAdminNodes = async () => {
    const params = new URLSearchParams({ include_occupancy: 'false' });
    if (roleFilter !== 'all') params.set('role', roleFilter);
    return adminApi.get<AdminNodeResponse[]>(`/v1/nodes?${params.toString()}`);
  };

  const buildNodeView = (admin: AdminNodeResponse): NodeView => ({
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
    k8s_node_name: admin.k8s_node_name,
    k8s_node_present: admin.k8s_node_present,
    cordoned: admin.cordoned,
    node_group_id: admin.node_group_id,
    runtime_installations: admin.runtime_installations,
    // An API that predates the field sends none.
    instance_id: admin.instance_id ?? null,
  });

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
  // The explicit triggers: a page change, Refresh, a node action, or a list
  // refresh that changes which rows are on the page.
  const loadOccupancy = () => occupancyFill.restart(fillOccupancyTargets);

  const loadNodes = async ({
    showLoading = true,
    suppressError = false,
  }: { showLoading?: boolean; suppressError?: boolean } = {}) => {
    if (showLoading) setLoadingNodes(true);
    try {
      const adminNodes = await fetchAdminNodes();
      const next = adminNodes.map((admin) => buildNodeView(admin));
      setNodes((previous) => mergeNodesMonotonic(previous, next));
      setNodeAgeReferenceMs(Date.now());
    } catch (err: any) {
      if (!suppressError) message.error(err.message);
      throw err;
    } finally {
      if (showLoading) setLoadingNodes(false);
    }
  };

  const maybeRefreshNodes = () => {
    if (loadingNodesRef.current) return;
    if (refreshingNodeStatusRef.current) return;
    if (document.hidden) return;
    void runLockedViewRefresh(
      nodeRefreshKey,
      () => loadNodes({ showLoading: false, suppressError: true }),
      { staleMs: VIEW_REFRESH_STALE_MS },
    ).catch(() => {});
  };

  useEffect(() => {
    loadingNodesRef.current = loadingNodes;
  }, [loadingNodes]);

  useEffect(() => {
    refreshingNodeStatusRef.current = refreshingNodeStatus;
  }, [refreshingNodeStatus]);

  // Counts are per node, so they outlive a role filter change; the rows the
  // new list puts on the page are counted once it loads.
  useEffect(() => {
    void loadNodes().then(() => markViewRefreshed(nodeRefreshKey)).catch(() => {});
    const interval = setInterval(maybeRefreshNodes, VIEW_REFRESH_INTERVAL_MS);
    const occupancyInterval = setInterval(() => {
      if (document.hidden) return;
      occupancyFill.poll(fillOccupancyTargets);
    }, OCCUPANCY_REFRESH_MS);
    return () => {
      clearInterval(interval);
      clearInterval(occupancyInterval);
    };
  }, [roleFilter]);

  useEffect(() => () => {
    if (refreshCooldownTimerRef.current) {
      clearTimeout(refreshCooldownTimerRef.current);
    }
  }, []);

  const refreshNodeStatus = async (force: boolean) => {
    refreshingNodeStatusRef.current = true;
    setRefreshingNodeStatus(true);
    try {
      await loadNodes({ showLoading: false });
      void loadOccupancy();
      markViewRefreshed(nodeRefreshKey);
      if (force) {
        message.success('Nodes refreshed');
      }
    } catch (err: any) {
      message.error(err.message);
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
      await loadNodes({ showLoading: false });
      void loadOccupancy();
      message.success('Node registered');
    } catch (err: any) {
      message.error(err.message);
    }
  };

  const handleDelete = async (id: string) => {
    setDeletingNodeId(id);
    try {
      await adminApi.delete(`/v1/nodes/${id}`);
      await loadNodes({ showLoading: false });
      void loadOccupancy();
      message.success('Node deleted');
    } catch (err: any) {
      message.error(err.message);
    } finally {
      setDeletingNodeId(null);
    }
  };

  const handleReconcileNetworkPolicy = async (id: string) => {
    const node = nodes.find((node) => node.id === id);
    const disabledReason = node ? reconcileUnavailableReason(node) : null;
    if (disabledReason) {
      message.warning(disabledReason);
      return;
    }
    setReconcilingNodeId(id);
    try {
      await adminApi.post(`/v1/nodes/${id}/network-policy:reconcile`);
      await loadNodes({ showLoading: false });
      void loadOccupancy();
      message.success('Network policy reconcile queued');
    } catch (err: any) {
      message.error(err.message);
    } finally {
      setReconcilingNodeId(null);
    }
  };

  // Sends `mode` explicitly rather than relying on the API default, so the
  // dashboard's behavior is pinned here instead of tracking a server-side
  // default it doesn't display.
  const handleDrain = async (id: string, mode: DrainMode) => {
    setDrainingNodeId(id);
    try {
      await adminApi.post(`/v1/nodes/${id}:drain`, { mode });
      message.success('Node drain initiated — waiting for resident sandboxes to leave');
    } catch (err: any) {
      message.error(err.message);
    } finally {
      setDrainingNodeId(null);
      void loadNodes({ showLoading: false }).catch(() => {});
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
      void loadNodes({ showLoading: false }).catch(() => {});
      void loadOccupancy();
    }
  };

  // Forced drain, End hold now and terminate, once typed. A refused
  // terminate, and a v2 drain's refusal, lists its reasons rather than the
  // API's JSON.
  const handleTypedAction = async (node: NodeView, item: NodeAction) => {
    try {
      await adminApi.post(`/v1/nodes/${node.id}:${item.action}`, item.body);
      message.success(`${item.label} requested`);
    } catch (err: any) {
      const v2 = isV2Drain(node) || isV2DrainBody(item.body);
      // End hold now's body names no engine: refused on a node with no drain
      // left, the drain it was for has ended.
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
      void loadNodes({ showLoading: false }).catch(() => {});
      void loadOccupancy();
    }
  };

  const livenessOf = (node: NodeView) => nodeLiveness(node, nodeAgeReferenceMs);
  const sortFacts = (node: NodeView): NodeSortFacts => ({
    liveness: node.role === 'cluster' ? null : livenessOf(node),
  });
  const { listed: visibleNodes, fleet, gone, hidden } = listedNodes(
    nodes,
    { heartbeat: heartbeatFilter, text: textFilter, showGone, focus },
    livenessOf,
  );
  const filtersNarrow = heartbeatFilter !== 'all' || textFilter !== '' || focus !== 'all';
  const onlyHidden = visibleNodes.length === 0 && hidden > 0;
  const previewTargets = listedWorkers(visibleNodes);
  // Display order, and with it which rows are on the table's page and
  // counted.
  const sortedNodes = sortNodes(visibleNodes, sort?.key ?? null, sort?.order ?? null, sortFacts);
  // The table's page, clamped as the table clamps it when the rows shrink.
  const tableCurrent = Math.min(tablePage.current, Math.max(1, Math.ceil(visibleNodes.length / tablePage.pageSize)));
  const pageTargets = pageOccupancyTargets(sortedNodes, tableCurrent, tablePage.pageSize);
  // The fill counts the rows in display order, so a reorder of the same rows
  // only changes the order later fills read them in. Declared before the
  // restart below, so when the rows change the ref is fresh before it reads it.
  useEffect(() => {
    occupancyTargets.current = pageTargets;
  }, [pageTargets.join(',')]);
  // Changing the page, or a list refresh that changes which rows are on it,
  // aborts the fill in flight and counts the visible rows again; the key
  // ignores their order.
  const pageTargetsKey = [...pageTargets].sort().join(',');
  useEffect(() => {
    loadOccupancy();
  }, [pageTargetsKey]);

  // Previews every listed worker node, on every page of the table, at most
  // PREVIEW_ALL_CONCURRENCY at once. Each is read-only on its node, so
  // nothing asks for confirmation.
  const startPreviewAll = () => {
    previewAllAbort.current?.abort();
    const abort = new AbortController();
    previewAllAbort.current = abort;
    const targets = previewTargets;
    setPreviewAll({ total: targets.length, rows: [], running: true });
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

  // Antd sorts nothing itself (`sorter: true`); the order comes from `sortNodes`.
  const sortable = (key: NodeSortKey) => ({
    key,
    sorter: true,
    sortOrder: sort?.key === key ? sort.order : null,
  });
  const onSortChange = (sorter: SorterResult<NodeView> | SorterResult<NodeView>[]) => {
    const chosen = Array.isArray(sorter) ? sorter[0] : sorter;
    const key = chosen?.columnKey;
    setSort(chosen?.order && isNodeSortKey(key) ? { key, order: chosen.order } : null);
  };

  const stopPreviewAll = () => {
    previewAllAbort.current?.abort();
    setPreviewAll((current) => (current ? { ...current, running: false } : current));
  };

  const readinessRows = previewAll?.rows.filter((row): row is PreviewRow => row !== undefined) ?? [];
  const readinessByNode = new Map(readinessRows.map((row) => [row.nodeId, row]));
  const substrates = new Set(visibleNodes.map((node) => node.managed_by));
  const mixed = differingNodeFacts(visibleNodes);
  const showSubstrate = mixed.substrate || sort?.key === 'substrate';
  const runtimes = mixed.runtimes ? ['runtimes differ']
    : new Set(visibleNodes.flatMap((node) => runtimeInstallationLines(node.runtime_installations) ?? []));
  const renderDrain = (record: NodeView) => {
    // A v2 drain, its cancel included, which has no phase: the node's
    // last report in one line, and its phase as v1 shows it.
    const v2 = isV2Drain(record) ? readDrain(record.drain) ?? undefined : undefined;
    if (!record.drain_phase) {
      if (v2) return <Tag>{compactDrainCell(v2, nodeAgeReferenceMs)}</Tag>;
      return record.drain_engine ? <Tag>{record.drain_engine} · no phase</Tag> : null;
    }
    const phase = record.drain_phase;
    const otherEngine = unknownEngine(record);
    if (otherEngine) return <Tag color={drainPhaseColor(phase)}>{`${phase} · ${otherEngine}`}</Tag>;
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
        <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{tooltipV2}</span>}>
          <Space orientation="vertical" size={2}>
            <Tag color={drainPhaseColor(phase)}>{elapsedV2 ? `${phase} · v2 · ${elapsedV2}` : `${phase} · v2`}</Tag>
            {v2 ? <Text style={{ fontSize: 12 }}>{compactDrainCell(v2, nodeAgeReferenceMs)}</Text> : null}
          </Space>
        </Tooltip>
      );
    }
    const elapsed = record.drain_started_at
      ? formatIsoAge(record.drain_started_at, nodeAgeReferenceMs)
      : null;
    // An absent mode means the column is NULL — a drain that predates it, or
    // a row nobody touched. Every reader resolves that to gentle, so the
    // label has to say gentle rather than blank or forced.
    const mode: DrainMode = record.drain_mode ?? 'gentle';
    const label = elapsed ? `${phase} · ${mode} · ${elapsed}` : `${phase} · ${mode}`;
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
      <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{tooltip}</span>}>
        <Tag color={drainPhaseColor(phase)}>{label}</Tag>
      </Tooltip>
    );
  };

  const nodeColumns: ColumnsType<NodeView> = [
    {
      title: 'Name',
      dataIndex: 'name',
      ...sortable('name'),
      render: (_, record) => (
        <div style={{ overflowWrap: 'anywhere' }}>
          <Link href={`/dashboard/nodes/${record.id}`}>{shownName(record)}</Link>
          {gone.has(record.id) ? (
            <div><Tooltip title={GONE_HINT}><Tag style={{ whiteSpace: 'normal' }}>{GONE_REASON}</Tag></Tooltip></div>
          ) : null}
          <div style={{ fontSize: 12 }}>
            <Text type="secondary" style={{ fontSize: 'inherit' }}>
              {[record.address, record.node_api_endpoint].filter((value) => value && value !== record.name).join(' · ')}
            </Text>
            {record.instance_id ? (
              <Text type="secondary" copyable style={{ fontSize: 'inherit', marginInlineStart: 8 }}>{record.instance_id}</Text>
            ) : null}
          </div>
        </div>
      ),
    },
    {
      title: 'Role',
      width: mixed.runtimes ? 196 : mixed.group || showSubstrate ? 120 : 86,
      ...sortable('role'),
      render: (_, record) => {
        const group = record.node_group_id ? `Group ${record.node_group_id}` : 'Group not reported';
        const lines = runtimeInstallationLines(record.runtime_installations);
        const installed = lines === null ? 'Runtimes not reported' : lines.join(' · ') || 'No runtimes';
        return (
          <div style={{ overflowWrap: 'anywhere' }}>
            <Tooltip trigger={['hover', 'focus']} title={[record.managed_by, group, installed].join(' · ')}>
              <span tabIndex={0}>{record.role}</span>
            </Tooltip>
            {showSubstrate ? <div><Text type="secondary">{record.managed_by}</Text></div> : null}
            {mixed.group && record.node_group_id ? (
              <div><Text type="secondary" style={{ fontSize: 12, whiteSpace: 'nowrap' }}>group {record.node_group_id.slice(0, 8)}</Text></div>
            ) : null}
            {mixed.runtimes ? <div><Text type="secondary">{installed}</Text></div> : null}
          </div>
        );
      },
    },
    {
      title: 'Liveness',
      width: 206,
      ...sortable('liveness'),
      render: (_, record) => renderNodeLiveness(record, nodeAgeReferenceMs),
    },
    {
      title: 'State',
      width: 172,
      ...sortable('state'),
      render: (_, record) => (
        <div>
          {record.state || 'registered'}{' '}
          {record.cordoned ? (
            <Tooltip title="The Kubernetes node is unschedulable">
              <Tag color="orange">cordoned</Tag>
            </Tooltip>
          ) : null}
          <div>{renderDrain(record)}</div>
          {record.drain_last_error ? <Tooltip title={record.drain_last_error}><Tag color="red">drain error</Tag></Tooltip> : null}
        </div>
      ),
    },
    {
      title: 'V2 drain readiness',
      key: 'drain-readiness',
      hidden: !previewAll,
      width: 144,
      render: (_, node) => {
        if (node.role !== 'worker') return null;
        const row = readinessByNode.get(node.id);
        return (
          <div data-readiness-node={node.id} style={{ minWidth: 144 }}>
            <ReadinessBadge result={row?.readiness} failure={row?.failure} />
            {row?.readiness.verdict === 'unknown' && (
              row.failure || row.readiness.reasons.length || row.readiness.pending?.length || row.readiness.blocked?.length
            ) ? (
              <Button
                size="small"
                type="link"
                aria-label={`View details: drain readiness for ${shownName(node)}`}
                onClick={() => setPreviewDetails({ name: shownName(node), row })}
              >
                View details
              </Button>
            ) : null}
          </div>
        );
      },
    },
    {
      title: 'Sandboxes',
      width: 150,
      render: (_, record) => {
        if (record.role === 'cluster') return <Text type="secondary">—</Text>;
        const row = occupancy.get(record.id);
        const counts = row?.counted ?? null;
        // Slots come with every node read, so their warning does not wait on
        // the separate sandbox count.
        const slots = record.network_slots;
        const slot = (value: number | null | undefined) => value ?? '—';
        const unhealthySlots = (slots?.degraded ?? 0) + (slots?.quarantined ?? 0);
        const slotLines = slots
          ? [
              `network slots leased: ${slot(slots.leased)} of ${slot(slots.total)} (max ${slot(slots.max_slots)})`,
              `ready ${slot(slots.ready)}, degraded ${slot(slots.degraded)}, quarantined ${slot(slots.quarantined)}`,
            ]
          : [];
        const slotWarning = unhealthySlots > 0 ? <Tag color="orange">{unhealthySlots} slots unhealthy</Tag> : null;
        if (!counts) {
          // Unavailable: the count failed, or the API could not count the node.
          const label = row?.unavailable
            ? <Tag color="warning">occupancy unavailable</Tag>
            : occupancyPending.has(record.id)
              ? <Text type="secondary"><LoadingOutlined /> counting</Text>
              : <Text type="secondary">not computed</Text>;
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
              <Button type="link" size="small" style={{ padding: 0 }} onClick={() => void loadNodeSandboxes(record)}>
                {counts.sandboxes_active} active
              </Button>
              {stale ? <Tag>stale</Tag> : null}
              {counts.sandboxes_local_snapshots ? <Tag>{counts.sandboxes_local_snapshots} local snaps</Tag> : null}
              {slotWarning}
            </Space>
          </Tooltip>
        );
      },
    },
    {
      title: 'Reconciler',
      width: 132,
      render: (_, record) => renderReconciler(record, nodeAgeReferenceMs),
    },
    {
      title: 'Actions',
      width: 148,
      render: (_, record) => {
        // The node page's rules (`nodeActions`), so the Direct substrate's
        // 501 and the phases each action is accepted from live in one place.
        const offered = nodeActions(record, substrate);
        const gentleDrain = offered.find((a) => a.label === 'Drain');
        // A v1 drain's switch to forced, or a v2 drain's end of its hold.
        const forcedDrain = offered.find((a) => a.label === 'Forced drain' || a.label === 'End hold now');
        const terminate = offered.find((a) => a.action === 'terminate');
        const canDrain = !!gentleDrain;
        const canUndrain = offered.some((a) => a.action === 'undrain');
        return (
          <Space size={4}>
            {(record.role === 'worker' || record.role === 'builder') && (
              <Tooltip title={reconcileUnavailableReason(record) || 'Reconcile network policies'}>
                <Button
                  type="text"
                  size="small"
                  className="icon-action-btn"
                  icon={<SyncOutlined />}
                  aria-label="Reconcile network policies"
                  loading={reconcilingNodeId === record.id}
                  disabled={!!reconcileUnavailableReason(record)}
                  onClick={() => handleReconcileNetworkPolicy(record.id)}
                />
              </Tooltip>
            )}
            {canDrain && (
              // Gentle only here. A destructive action must never sit on a
              // confirm dialog's cancel slot — that slot universally means
              // "back out", so the click a user reaches for to abort would
              // instead suspend and migrate every sandbox on the node. Forced
              // drain has its own button and a typed confirmation.
              <Popconfirm
                title="Drain this node?"
                description={gentleDrain!.confirm}
                okText="Drain"
                placement="topRight"
                styles={{ root: { maxWidth: 420 } }}
                onConfirm={() => handleDrain(record.id, 'gentle')}
              >
                <Tooltip title="Drain">
                  <Button
                    type="text"
                    size="small"
                    className="icon-action-btn"
                    icon={<PauseCircleOutlined />}
                    aria-label="Drain"
                    loading={drainingNodeId === record.id}
                  />
                </Tooltip>
              </Popconfirm>
            )}
            {forcedDrain && (
              <Tooltip
                title={forcedDrain.label === 'End hold now'
                  ? 'End the v2 drain\'s hold now'
                  : record.drain_phase === 'draining' ? 'Switch to a forced drain' : 'Forced drain'}
              >
                <Button
                  type="text"
                  size="small"
                  className="icon-action-btn"
                  danger
                  icon={<ThunderboltOutlined />}
                  aria-label={forcedDrain.label}
                  onClick={() => setTypedAction({ node: record, item: forcedDrain })}
                />
              </Tooltip>
            )}
            {canUndrain && (
              <Tooltip title="Undrain">
                <Button
                  type="text"
                  size="small"
                  className="icon-action-btn"
                  icon={<PlayCircleOutlined />}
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
                  className="icon-action-btn"
                  danger
                  icon={<PoweroffOutlined />}
                  aria-label="Terminate"
                  onClick={() => setTypedAction({ node: record, item: terminate })}
                />
              </Tooltip>
            )}
            {record.managed_by === 'space' ? (
              <Popconfirm title="Delete this node?" onConfirm={() => handleDelete(record.id)}>
                <Tooltip title="Delete">
                  <Button
                    type="text"
                    size="small"
                    className="icon-action-btn"
                    danger
                    icon={<DeleteOutlined />}
                    loading={deletingNodeId === record.id}
                    aria-label="Delete"
                  />
                </Tooltip>
              </Popconfirm>
            ) : (
              <Tooltip title="Lifecycle managed by Kubernetes">
                <Text type="secondary">—</Text>
              </Tooltip>
            )}
          </Space>
        );
      },
    },
  ];

  return (
    <div className="compact-table">
      <Drawer
        title={`Sandboxes on ${selectedNode?.name || selectedNode?.id || 'node'}`}
        open={selectedNode !== null}
        size={760}
        onClose={() => { ++sandboxRequest.current; setSelectedNode(null); }}
      >
        <p>Active and target placements recorded for this node. Open a sandbox for runtime details.</p>
        {sandboxError && <Alert type="error" title={sandboxError} action={<Button onClick={() => selectedNode && void loadNodeSandboxes(selectedNode)}>Retry</Button>} />}
        <Table
          rowKey="id"
          loading={loadingSandboxes}
          dataSource={sandboxPage?.sandboxes ?? []}
          size="small"
          scroll={{ y: 'calc(100vh - 300px)' }}
          pagination={false}
          columns={[
            { title: 'Sandbox', dataIndex: 'id', width: 360, render: (id: string) => <Link href={`/dashboard/sandboxes/${publicSandboxIdFromAny(id)}`}>{publicSandboxIdFromAny(id)}</Link> },
            { title: 'Lifecycle', dataIndex: 'lifecycle', width: 120 },
            { title: 'Placement', render: (_, row) => [row.active_node_id === selectedNode?.id ? 'active' : '', row.target_node_id === selectedNode?.id ? 'target' : ''].filter(Boolean).join(', ') },
          ]}
        />
        <Space style={{ marginTop: 16 }}>
          <Button disabled={loadingSandboxes} onClick={() => selectedNode && void loadNodeSandboxes(selectedNode)}>First page</Button>
          <Button disabled={loadingSandboxes || !sandboxPage?.next_after} onClick={() => selectedNode && sandboxPage?.next_after && void loadNodeSandboxes(selectedNode, sandboxPage.next_after)}>Next 100</Button>
        </Space>
      </Drawer>
      <style>{`
        .compact-table .ant-table-cell { padding: 6px 8px !important; }
        .compact-table .ant-table-cell .ant-tag { white-space: normal; overflow-wrap: anywhere; }
        .compact-table .icon-action-btn { padding-inline: 6px; }
        .compact-table .icon-action-btn .anticon { font-size: 17px; }
        .fleet-summary { display: flex; flex-wrap: wrap; align-items: center; gap: 12px 24px; margin: 16px 0; }
        .fleet-stat { position: relative; display: flex; gap: 7px; align-items: baseline; }
        .fleet-stat strong { font-size: 20px; font-variant-numeric: tabular-nums; }
        .fleet-stat button { position: static; padding: 0; height: auto; }
        .fleet-stat button::after { content: ''; position: absolute; inset: 0; }
      `}</style>
      <Space align="center" wrap style={{ width: '100%', justifyContent: 'space-between' }}>
        <Title level={3} style={{ margin: 0 }}>Nodes</Title>
        <Space>
          <Text type="secondary">
            {previewTargets.length} listed {previewTargets.length === 1 ? 'worker' : 'workers'}
          </Text>
          <Tooltip title={PREVIEW_TOOLTIP}>
            <Button
              icon={<EyeOutlined />}
              loading={previewAll?.running}
              disabled={previewTargets.length === 0}
              onClick={startPreviewAll}
            >
              Check all listed workers
            </Button>
          </Tooltip>
          <Button
            icon={<ReloadOutlined />}
            loading={refreshingNodeStatus || loadingNodes}
            disabled={refreshCooldown}
            onClick={() => {
              if (refreshCooldownRef.current) return;
              startRefreshCooldown();
              void refreshNodeStatus(true);
            }}
          >
            Refresh
          </Button>
        </Space>
      </Space>

      {substrate === 'space' && (
        <Card size="small" title="Register direct node" style={{ marginBottom: 24 }}>
          <Form
            form={form}
            layout="vertical"
            onFinish={handleCreate}
            initialValues={{ role: 'worker', verify: true }}
          >
            <Space wrap align="start">
              <Form.Item name="name" label="Name">
                <Input placeholder="worker-a" style={{ width: 180 }} />
              </Form.Item>
              <Form.Item name="role" label="Role" rules={[{ required: true }]}>
                <Select options={roleOptions} style={{ width: 130 }} />
              </Form.Item>
              <Form.Item
                name="node_api_endpoint"
                label="Node API endpoint"
                rules={[{ required: true, message: 'Endpoint required' }]}
              >
                <Input placeholder={endpointPlaceholder} style={{ width: 240 }} />
              </Form.Item>
              <Form.Item name="address" label="Address">
                <Input placeholder="10.0.0.12" style={{ width: 160 }} />
              </Form.Item>
              <Form.Item name="verify" valuePropName="checked" label=" ">
                <Checkbox>Verify NodeInfo</Checkbox>
              </Form.Item>
              <Form.Item label=" ">
                <Button type="primary" htmlType="submit" icon={<PlusOutlined />}>Register</Button>
              </Form.Item>
            </Space>
          </Form>
        </Card>
      )}
      {previewAll ? (
        <DrainPreviewAll
          total={previewAll.total}
          checked={readinessRows.length}
          running={previewAll.running}
          onCancel={stopPreviewAll}
        />
      ) : null}
      <div className="fleet-summary">
        {([
          ['all', 'Current nodes', fleet.current],
          ['stale', 'Not live', fleet.notLive],
          ['draining', 'Draining', fleet.draining],
          ['cordoned', 'Cordoned', fleet.cordoned],
        ] as const).map(([key, label, count]) => (
          <div key={key} className="fleet-stat">
            <Text strong type={count && key === 'stale' ? 'danger' : undefined}>{count}</Text>
            <Button type="link" onClick={() => selectFleet(key)}>{label}</Button>
          </div>
        ))}
        <Tooltip title={GONE_HINT}>
          <div className="fleet-stat"><Text strong>{nodes.length - fleet.current}</Text><Text type="secondary">Gone</Text></div>
        </Tooltip>
        <Space style={{ marginInlineStart: 'auto' }}>
          <Checkbox
            checked={showGone}
            aria-labelledby="show-gone gone-reason"
            aria-describedby="hidden-nodes"
            onChange={(event) => { setShowGone(event.target.checked); firstPage(); }}
          >
            <span id="show-gone">Show gone nodes</span>
          </Checkbox>
          <Text type={onlyHidden ? 'warning' : 'secondary'}>
            <span id="hidden-nodes" aria-live="polite">{hidden} hidden</span>
            {' · '}<span id="gone-reason">{GONE_REASON}</span>
          </Text>
        </Space>
      </div>
      <Space style={{ marginBottom: 12 }} wrap>
        <Select
          aria-label="Role"
          value={roleFilter}
          onChange={(role) => { setRoleFilter(role); firstPage(); }}
          style={{ width: 140 }}
          options={[{ label: 'All roles', value: 'all' }, ...roleOptions]}
        />
        <Select
          aria-label="Heartbeat"
          value={heartbeatFilter}
          onChange={(heartbeat) => { setHeartbeatFilter(heartbeat); firstPage(); }}
          style={{ width: 230 }}
          options={[
            { label: 'Any heartbeat', value: 'all' },
            { label: 'Stale or no heartbeat', value: 'stale' },
            { label: 'Fresh heartbeat', value: 'fresh' },
          ]}
        />
        <Input
          allowClear
          aria-label="Filter nodes"
          prefix={<SearchOutlined />}
          placeholder="Name, address or instance ID"
          value={textInput}
          onChange={(event) => setTextInput(event.target.value)}
          style={{ width: 330 }}
        />
        <Space.Compact>
          <Select
            aria-label="Sort by"
            prefix={<Text type="secondary" style={{ marginInlineEnd: 6 }}>Sort by</Text>}
            value={sort?.key ?? 'api'}
            options={sortOptions}
            style={{ width: 202 }}
            onChange={(key) => {
              setSort(isNodeSortKey(key) ? { key, order: 'ascend' } : null);
              firstPage();
            }}
          />
          <Button
            disabled={!sort}
            aria-label={descending ? 'Sort ascending' : 'Sort descending'}
            title={!sort ? 'Choose a sort key first' : descending ? 'Descending. Switch to ascending' : 'Ascending. Switch to descending'}
            icon={descending ? <ArrowDownOutlined /> : <ArrowUpOutlined />}
            onClick={() => {
              if (sort) setSort({ key: sort.key, order: descending ? 'ascend' : 'descend' });
              firstPage();
            }}
          />
        </Space.Compact>
        {focus !== 'all' ? (
          <Tag closable onClose={() => { setFocus('all'); firstPage(); }}>{focus} only</Tag>
        ) : null}
        {filtersNarrow ? <Text type="secondary">{visibleNodes.length} of {nodes.length} nodes</Text> : (
          <Text type="secondary" style={{ fontSize: 12 }}>
            {[...substrates, ...runtimes].join(' · ')}
          </Text>
        )}
      </Space>
      <Table
        columns={nodeColumns}
        scroll={{ x: previewAll ? 1300 : 1140 }}
        locale={onlyHidden ? {
          emptyText: (
            <Space>
              <Text>Only hidden nodes match. Their Kubernetes Nodes were not found.</Text>
              <Button onClick={() => { setShowGone(true); firstPage(); }}>Show matches</Button>
            </Space>
          ),
        } : undefined}
        dataSource={sortedNodes}
        rowKey="id"
        loading={loadingNodes}
        size="small"
        pagination={{ ...tablePagination('nodes', NODES_PAGE_SIZE), current: tableCurrent, pageSize: tablePage.pageSize }}
        onChange={(pagination, _filters, sorter, { action }) => {
          if (action === 'sort') onSortChange(sorter);
          setTablePage((prev) => nextTablePage(prev, action, pagination));
        }}
        style={{ marginBottom: 24 }}
      />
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
        title={typedAction ? `${typedAction.item.label} ${typedAction.node.name ?? typedAction.node.id}?` : ''}
        explanation={typedAction?.item.confirm ?? ''}
        phrase={typedAction ? confirmationPhrase(typedAction.node) : ''}
        okText={typedAction?.item.label ?? 'OK'}
        onCancel={() => setTypedAction(null)}
        onConfirm={async () => {
          if (!typedAction) return;
          // The dialog's node is the row it opened on; the list polls on.
          const seen = (n: NodeView) => drainSeen({
            drain_engine: n.drain_engine,
            drain_phase: n.drain_phase,
            drain: isV2Drain(n) ? readDrain(n.drain) : null,
          });
          const current = nodes.find((n) => n.id === typedAction.node.id);
          if (current && closesOnDrainChange(typedAction.item, seen(typedAction.node), seen(current))) {
            message.warning(DRAIN_CHANGED);
            setTypedAction(null);
            return;
          }
          await handleTypedAction(typedAction.node, typedAction.item);
          setTypedAction(null);
        }}
      />
    </div>
  );
}

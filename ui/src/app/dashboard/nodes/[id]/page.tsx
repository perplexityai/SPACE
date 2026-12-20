import { useEffect, useRef, useState } from 'react';
import { Link, useLocation, useParams, useSearchParams } from 'wouter';
import {
  Alert,
  App,
  Button,
  Collapse,
  Descriptions,
  Result,
  Select,
  Space,
  Switch,
  Table,
  Tabs,
  Tooltip,
  Typography,
  type TableColumnsType,
} from 'antd';
import {
  IconActivity,
  IconArrowLeft,
  IconCpu,
  IconEye,
  IconRefresh,
  IconServer,
  IconShieldLock,
} from '@tabler/icons-react';

import { adminApi } from '@/lib/api';
import { useAuth } from '@/lib/auth';
import {
  UPLOAD_ACCEPTED_MEANS,
  UPLOAD_RETRY_ORDER,
  uploadLeftOut,
  nodeActions,
  type ForceUploadResponse,
  type NodeAction,
} from '@/lib/node-actions';
import { countLabel, nodeReadFailure, type NodeCounts } from '@/lib/node-detail';
import {
  AUDIT_EVENT_MAX_LIMIT,
  confirmationPhrase,
  drainElapsedMs,
  drainHistory,
  formatDuration,
  drainStage,
  groupHolds,
  heartbeat,
  historyMayBeTruncated,
  holdGatesLabel,
  holdSentence,
  kubeNodePresence,
  residencyLabel,
  terminateRefusal,
  type ActionRefusal,
  type AuditEventRow,
  type NodeHold,
  type NodeHoldsResponse,
} from '@/lib/node-drain';
import { TypedConfirmModal } from '@/components/typed-confirm-modal';
import { DrainPreviewPanel } from '@/components/drain-preview';
import { DrainProgressPanel, DrainProgressUnreadable, HoldPicker } from '@/components/drain-progress';
import { MetricCard, PageHeader, SectionPanel, StatusPill, type SemanticTone } from '@/components/ui-primitives';
import {
  DRAIN_CHANGED,
  HOLD_PRESETS,
  controllerTerminateRefusal,
  closesOnDrainChange,
  drainSeen,
  holdDeadlineMs,
  holdNotice,
  isV2Drain,
  isV2DrainBody,
  parseHoldSeconds,
  readDrain,
  shortenLengthens,
  unknownEngine,
  v2DrainBodyFor,
  v2DrainRefusal,
  v2HoldRefusal,
  type DrainSeen,
} from '@/lib/drain-progress';
import {
  DRAIN_PREVIEW_TIMEOUT_MS,
  PREVIEW_TOOLTIP,
  failedReadiness,
  previewFailure,
  previewPath,
  type DrainPreview,
  type PreviewFailure,
  type Readiness,
} from '@/lib/drain-preview';
import { serialReads, withTimeout, type SerialReads } from '@/lib/serial-reads';
import { publicSandboxIdFromAny } from '@/lib/sandbox-id';
import { STORED_LIFECYCLE_FILTER_STATES } from '@/lib/sandbox-lifecycle';
import type { AdminNodeResponse, NodeHealthStatus } from '@/lib/types';
import { cordonedText, runtimeInstallationLines } from '@/lib/node-state';

const { Text, Title } = Typography;

type NodeDetailTab = 'overview' | 'drain' | 'sandboxes';
const NODE_DETAIL_TABS: readonly NodeDetailTab[] = ['overview', 'drain', 'sandboxes'];

function parseNodeDetailTab(params: URLSearchParams): NodeDetailTab {
  const raw = params.get('tab');
  return (NODE_DETAIL_TABS as readonly string[]).includes(raw ?? '') ? (raw as NodeDetailTab) : 'overview';
}

interface NodeSandboxPage {
  sandboxes: {
    id: string;
    lifecycle: string;
    active_node_id: string | null;
    target_node_id: string | null;
    lifecycle_changed_at?: string;
  }[];
  next_cursor?: string | null;
}

function formatUnix(secs: number) {
  return secs ? <span className="space-tabular">{new Date(secs * 1000).toLocaleString()}</span> : '-';
}

const NODE_POLL_MS = 5_000;
const HISTORY_POLL_MS = 15_000;
const COUNTS_POLL_MS = 30_000;
const READ_TIMEOUT_MS = 30_000;

type ReadMode = 'poll' | 'next';

function drainPhaseTone(phase: string | null): SemanticTone {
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

function roleTone(role: string): SemanticTone {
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

export default function NodeDetailPage() {
  const { message, modal } = App.useApp();
  const { id } = useParams<{ id: string }>();
  const [pathname] = useLocation();
  const [searchParams] = useSearchParams();
  const { substrate } = useAuth();

  const [activeTab, setActiveTab] = useState<NodeDetailTab>(() => parseNodeDetailTab(new URLSearchParams(searchParams.toString())));
  const mounted = useRef(true);
  const currentId = useRef(id);
  currentId.current = id;
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);
  const queryStr = searchParams.toString();
  useEffect(() => {
    setActiveTab(parseNodeDetailTab(new URLSearchParams(queryStr)));
  }, [queryStr]);

  const setTab = (next: NodeDetailTab) => {
    if (!mounted.current) return;
    setActiveTab(next);
    const params = new URLSearchParams(window.location.search);
    if (next === 'overview') params.delete('tab');
    else params.set('tab', next);
    const qs = params.toString();
    window.history.replaceState(null, '', qs ? `${pathname}?${qs}` : pathname);
  };

  const [node, setNode] = useState<AdminNodeResponse | null>(null);
  const [page, setPage] = useState<NodeSandboxPage | null>(null);
  const [pageError, setPageError] = useState<string | null>(null);
  const [cursor, setCursor] = useState<string | undefined>();
  const nodeReads = useRef(serialReads()).current;
  const countsReads = useRef(serialReads()).current;
  const pageReads = useRef(serialReads()).current;
  const eventsReads = useRef(serialReads()).current;
  const holdsReads = useRef(serialReads()).current;
  const nodeRequest = useRef(0);
  const countsRequest = useRef(0);
  const pageRequest = useRef(0);
  const eventsRequest = useRef(0);
  const holdsRequest = useRef(0);
  const nodeLoaded = useRef(false);
  const nodeGone = useRef(false);
  const holdsGone = useRef(false);
  const [loadedAtMs, setLoadedAtMs] = useState<number | null>(null);
  const [error, setError] = useState<{ status: number | null; message: string } | null>(null);
  const [refreshError, setRefreshError] = useState<string | null>(null);
  const [counts, setCounts] = useState<NodeCounts | null>(null);
  const [countsFailed, setCountsFailed] = useState(false);
  const [busy, setBusy] = useState<string | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());
  const [typedAction, setTypedAction] = useState<NodeAction | null>(null);
  const [typedSeen, setTypedSeen] = useState<DrainSeen | null>(null);
  const [holdChoice, setHoldChoice] = useState<number | 'custom'>(HOLD_PRESETS[1].seconds);
  const [holdCustom, setHoldCustom] = useState('');
  const [refusal, setRefusal] = useState<(ActionRefusal & { sandboxIds?: string[] }) | null>(null);
  const [events, setEvents] = useState<AuditEventRow[] | null>(null);
  const [eventsError, setEventsError] = useState<string | null>(null);
  const [holds, setHolds] = useState<NodeHoldsResponse | null>(null);
  const [holdsError, setHoldsError] = useState<{ status: number | null; message: string } | null>(null);
  const [historyLifecycles, setHistoryLifecycles] = useState<string[]>([]);
  const [failedDuringDrain, setFailedDuringDrain] = useState(false);
  const busyRef = useRef(false);
  const [preview, setPreview] = useState<DrainPreview | null>(null);
  const [previewError, setPreviewError] = useState<PreviewFailure | null>(null);
  const [previewing, setPreviewing] = useState(false);
  const [failedResult, setFailedResult] = useState<Readiness | null>(null);
  const previewRequest = useRef(0);

  const read = (reads: SerialReads, mode: ReadMode, run: () => Promise<void>) =>
    mode === 'poll' ? reads.poll(run) : reads.next(run);
  const get = <T,>(path: string) => withTimeout(READ_TIMEOUT_MS, (signal) => adminApi.get<T>(path, { signal }));

  const loadNode = (mode: ReadMode = 'next') => {
    const request = nodeRequest.current;
    return read(nodeReads, mode, () => get<AdminNodeResponse>(`/v1/nodes/${id}?include_occupancy=false`)
      .then((loaded) => {
        if (request !== nodeRequest.current) return;
        nodeLoaded.current = true;
        nodeGone.current = false;
        setNode(loaded);
        setLoadedAtMs(Date.now());
        setError(null);
        setRefreshError(null);
      })
      .catch((err: any) => {
        if (request !== nodeRequest.current) return;
        const status = typeof err?.status === 'number' ? err.status : null;
        const reason = err?.message || 'Failed to load node';
        if (status === 403 || status === 404) nodeGone.current = true;
        if (nodeReadFailure(status, nodeLoaded.current) === 'replace') {
          setError({ status, message: reason });
        } else {
          setRefreshError(reason);
        }
      }));
  };

  const loadCounts = (mode: ReadMode = 'next') => {
    const request = countsRequest.current;
    return read(countsReads, mode, () => get<AdminNodeResponse>(`/v1/nodes/${id}?include_occupancy=true`)
      .then((loaded) => {
        if (request !== countsRequest.current) return;
        if (loaded.occupancy_unavailable) {
          setCountsFailed(true);
          return;
        }
        setCounts({ sandboxes_active: loaded.sandboxes_active, sandboxes_local_snapshots: loaded.sandboxes_local_snapshots });
        setCountsFailed(false);
      })
      .catch(() => {
        if (request === countsRequest.current) setCountsFailed(true);
      }));
  };

  const drainStartedAt = node?.drain_started_at ?? null;
  const failedOnly = failedDuringDrain && !!drainStartedAt;
  const since = failedOnly ? drainStartedAt : null;
  const historyKey = JSON.stringify([historyLifecycles, since]);
  const historyParams = (after: string | undefined) => {
    const params = new URLSearchParams({ order: 'lifecycle_changed_desc' });
    for (const lifecycle of since ? ['failed'] : historyLifecycles) params.append('lifecycle', lifecycle);
    if (since) params.set('changed_since', since);
    if (after) params.set('cursor', after);
    return params;
  };

  const loadSandboxes = (after: string | undefined = cursor, mode: ReadMode = 'next') => {
    const request = pageRequest.current;
    const params = historyParams(after);
    if (mode === 'next') {
      setPage(null);
      setPageError(null);
    }
    return read(pageReads, mode, () => get<NodeSandboxPage>(`/v1/nodes/${id}/sandboxes?${params}`)
      .then((loaded) => {
        if (request !== pageRequest.current) return;
        setPage(loaded);
        setPageError(null);
      })
      .catch((err: any) => {
        if (request === pageRequest.current) setPageError(err?.message || 'Failed to load sandboxes');
      }));
  };

  const loadEvents = (mode: ReadMode = 'next') => {
    const request = eventsRequest.current;
    return read(eventsReads, mode, () => get<{ events: AuditEventRow[] }>(`/v1/audit-events?limit=${AUDIT_EVENT_MAX_LIMIT}`)
      .then((body) => {
        if (request !== eventsRequest.current) return;
        setEvents(body.events);
        setEventsError(null);
      })
      .catch((err: any) => {
        if (request === eventsRequest.current) setEventsError(err?.message || 'Failed to load the audit log');
      }));
  };

  const loadHolds = (mode: ReadMode = 'next') => {
    const request = holdsRequest.current;
    return read(holdsReads, mode, () => get<NodeHoldsResponse>(`/v1/nodes/${id}/holds`)
      .then((loaded) => {
        if (request !== holdsRequest.current) return;
        holdsGone.current = false;
        setHolds(loaded);
        setHoldsError(null);
      })
      .catch((err: any) => {
        if (request !== holdsRequest.current) return;
        const status = typeof err?.status === 'number' ? err.status : null;
        if (status === 403 || status === 404) holdsGone.current = true;
        setHoldsError({ status, message: err?.message || 'Failed to load what holds this node' });
      }));
  };

  const refreshAll = () => {
    void loadNode();
    void loadCounts();
    if (holdsShown.current) void loadHolds();
    void loadSandboxes();
    void loadEvents();
  };

  const pollSandboxesRef = useRef(() => {});
  const reloadSandboxesRef = useRef(() => {});
  useEffect(() => {
    pollSandboxesRef.current = () => void loadSandboxes(cursor, 'poll');
    reloadSandboxesRef.current = () => void loadSandboxes(cursor);
  }, [id, cursor, historyKey]);

  useEffect(() => {
    setFailedDuringDrain(false);
    setCursor(undefined);
  }, [drainStartedAt]);

  const holdsFor = node && (node.role === 'worker' || node.role === 'builder') ? node.id : null;
  const holdsShown = useRef(false);
  useEffect(() => {
    holdsShown.current = holdsFor !== null;
    if (holdsFor !== null) void loadHolds();
  }, [holdsFor]);

  useEffect(() => {
    nodeRequest.current += 1;
    countsRequest.current += 1;
    eventsRequest.current += 1;
    holdsRequest.current += 1;
    nodeLoaded.current = false;
    nodeGone.current = false;
    holdsGone.current = false;
    setNode(null);
    setLoadedAtMs(null);
    setError(null);
    setRefreshError(null);
    setCounts(null);
    setCountsFailed(false);
    setEvents(null);
    setEventsError(null);
    setHolds(null);
    setHoldsError(null);
    setRefusal(null);
    previewRequest.current += 1;
    setPreview(null);
    setPreviewError(null);
    setPreviewing(false);
    setFailedResult(null);
    void loadNode();
    void loadCounts();
    void loadEvents();
    const polling = () => !document.hidden && !busyRef.current && !nodeGone.current;
    let ticks = 0;
    const timer = setInterval(() => {
      setNowMs(Date.now());
      if (!polling()) return;
      ticks += 1;
      const ms = ticks * 1000;
      if (ms % NODE_POLL_MS === 0) void loadNode('poll');
      if (ms % HISTORY_POLL_MS === 0) {
        void loadEvents('poll');
        if (holdsShown.current && !holdsGone.current) void loadHolds('poll');
        pollSandboxesRef.current();
      }
      if (ms % COUNTS_POLL_MS === 0) void loadCounts('poll');
    }, 1000);
    const onVisible = () => {
      if (!polling()) return;
      setNowMs(Date.now());
      void loadNode('poll');
    };
    document.addEventListener('visibilitychange', onVisible);
    return () => {
      clearInterval(timer);
      document.removeEventListener('visibilitychange', onVisible);
    };
  }, [id]);

  useEffect(() => {
    pageRequest.current += 1;
    void loadSandboxes(cursor);
  }, [id, cursor, historyKey]);

  const showUploadResult = (result: ForceUploadResponse) => {
    const accepted = result.reuploaded.length;
    const failed = result.failed ?? [];
    const leftOut = uploadLeftOut(result);
    modal.info({
      title: `Upload requests accepted for ${accepted} sandbox${accepted === 1 ? '' : 'es'}${failed.length ? `; ${failed.length} not accepted` : ''}`,
      width: 640,
      content: (
        <Space orientation="vertical" size={4} style={{ width: '100%' }}>
          <Text>{UPLOAD_ACCEPTED_MEANS}</Text>
          {failed.length ? <Text strong>Requests that failed:</Text> : null}
          {failed.map((f) => (
            <Text key={f.sandbox_id} type="danger">{publicSandboxIdFromAny(f.sandbox_id)}: {f.error}</Text>
          ))}
          {leftOut.map((note) => <Text key={note}>{note}</Text>)}
          {leftOut.length || failed.length ? <Text type="secondary">{UPLOAD_RETRY_ORDER}</Text> : null}
        </Space>
      ),
    });
  };

  const send = async (item: NodeAction) => {
    const submittedId = id;
    setBusy(item.label);
    busyRef.current = true;
    setRefusal(null);
    nodeRequest.current += 1;
    countsRequest.current += 1;
    holdsRequest.current += 1;
    try {
      const result = await adminApi.post<ForceUploadResponse | unknown>(`/v1/nodes/${id}:${item.action}`, item.body);
      if (item.action === 'force-upload-local-snapshots' && result && typeof result === 'object' && 'reuploaded' in result) {
        showUploadResult(result as ForceUploadResponse);
      } else {
        message.success(`${item.label} requested`);
      }
    } catch (err: any) {
      const v2 = !!item.hold || isV2DrainBody(item.body);
      const holdOnly = item.hold === 'shorten' || (v2 && !item.hold && !(item.body as { engine?: unknown }).engine);
      const refused = item.action === 'terminate'
        ? terminateRefusal(err)
        : v2 ? (holdOnly ? v2HoldRefusal(err) : null) ?? v2DrainRefusal(err) : null;
      if (refused) {
        if (mounted.current && currentId.current === submittedId) {
          setRefusal(refused);
          setTab('drain');
        }
        message.error(refused.title);
      } else {
        message.error(err?.message || `${item.label} failed`);
      }
    } finally {
      reloadSandboxesRef.current();
      void loadCounts();
      if (holdsShown.current) void loadHolds();
      void loadEvents();
      await loadNode();
      busyRef.current = false;
      setBusy(null);
    }
  };

  const runPreview = () => {
    const request = ++previewRequest.current;
    setTab('drain');
    setPreviewing(true);
    setPreview(null);
    setPreviewError(null);
    setFailedResult(null);
    withTimeout(DRAIN_PREVIEW_TIMEOUT_MS, (signal) => adminApi.get<DrainPreview>(previewPath(id), { signal }))
      .then((loaded) => {
        if (request !== previewRequest.current) return;
        setPreview(loaded);
      })
      .catch((err: unknown) => {
        if (request !== previewRequest.current) return;
        setPreviewError(previewFailure(err));
        setFailedResult(failedReadiness(err));
      })
      .finally(() => {
        if (request === previewRequest.current) setPreviewing(false);
      });
  };

  const runAction = (item: NodeAction) => {
    if (item.typed) {
      if (item.hold) {
        setHoldChoice(HOLD_PRESETS[1].seconds);
        setHoldCustom('');
      }
      if (node) {
        setTypedSeen(drainSeen({
          drain_engine: node.drain_engine,
          drain_phase: node.drain_phase,
          drain: isV2Drain(node) ? readDrain(node.drain) : null,
        }));
      }
      setTypedAction(item);
      return;
    }
    modal.confirm({
      title: `${item.label} ${node?.name ?? id}?`,
      content: item.confirm,
      okText: item.label,
      okButtonProps: { danger: item.dangerous },
      focusable: { autoFocusButton: item.dangerous ? 'cancel' : 'ok' },
      onOk: () => send(item),
    });
  };

  if (error) {
    return (
      <Result
        status="warning"
        title={error.status === 404 ? 'Node not found' : 'Could not load the node'}
        subTitle={<>{error.message} <code>{id}</code></>}
        extra={
          <Space>
            {error.status !== 404 ? (
              <Button type="primary" icon={<IconRefresh size={16} stroke={1.75} />} onClick={refreshAll}>
                Retry
              </Button>
            ) : null}
            <Link href="/dashboard/nodes" style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
              <IconArrowLeft size={15} stroke={1.75} /> Nodes
            </Link>
          </Space>
        }
      />
    );
  }
  if (!node) return null;

  const slots = node.network_slots;
  const status = node.status;
  const health: NodeHealthStatus | null = status?.health ?? null;
  const hasHealth = node.role === 'worker' || node.role === 'builder';
  const previewable = node.role === 'worker';
  const v2Drain = isV2Drain(node);
  const drain = v2Drain ? readDrain(node.drain) : null;
  const otherEngine = unknownEngine(node);
  const terminateRefused = controllerTerminateRefusal(node);
  const holdSeconds = holdChoice === 'custom' ? parseHoldSeconds(holdCustom) : holdChoice;
  const holdLengthens = typedAction?.hold === 'shorten' && holdSeconds !== null && drain
    ? shortenLengthens(holdDeadlineMs(holdSeconds, node.drain_started_at, true, nowMs), drain.deadline)
    : null;
  const cordoned = cordonedText(node.cordoned);
  const runtimeLines = runtimeInstallationLines(node.runtime_installations);
  const beat = heartbeat(node, nowMs);
  const elapsed = drainElapsedMs(node, nowMs);
  const kubeNode = kubeNodePresence(node);
  const history = events ? drainHistory(events, node.id) : [];
  const actions = nodeActions(node, substrate);
  const uploadAction = actions.find((item) => item.action === 'force-upload-local-snapshots');
  const stage = drainStage(node);
  const holdGroups = holds ? groupHolds(holds.holds, stage, nowMs) : [];
  const residency = holds ? residencyLabel(holds.residency_evidence) : null;
  const terminateCounted = holds?.holds.filter((h) => h.counted_by.terminate).length ?? 0;
  const heldByTerms = holds ? holds.term_counts.resident + holds.term_counts.drain_blocker + holds.term_counts.active_resident > 0 : false;
  const activeHoldCount = holds
    ? holdGroups.filter((group) => group.key !== 'not_counted').reduce((sum, group) => sum + group.rows.length, 0)
    : 0;
  const activeHoldLabel = holds?.truncated ? `${activeHoldCount}+` : activeHoldCount;
  const unhealthySlots = (slots?.degraded ?? 0) + (slots?.quarantined ?? 0);
  const nothingHolds = 'Nothing holds this node: no sandbox the drain or terminate counts.';
  const age = (at: string) => formatDuration(nowMs - new Date(at).getTime());
  const historyIgnored = page !== null && !('next_cursor' in page);

  const holdColumns: TableColumnsType<NodeHold> = [
    {
      title: 'Sandbox',
      dataIndex: 'sandbox_id',
      width: 300,
      render: (sid: string) => (
        <Link href={`/dashboard/sandboxes/${publicSandboxIdFromAny(sid)}`}>
          <code>{publicSandboxIdFromAny(sid)}</code>
        </Link>
      ),
    },
    {
      title: 'Lifecycle',
      width: 190,
      render: (_, h) => (
        <Space size={4}>
          <StatusPill tone="neutral">{h.lifecycle}</StatusPill>
          <Tooltip title={`changed ${new Date(h.lifecycle_changed_at).toLocaleString()}`}>
            <Text type="secondary" className="space-tabular">{age(h.lifecycle_changed_at)}</Text>
          </Tooltip>
        </Space>
      ),
    },
    {
      title: 'Why',
      render: (_, h) => holdNotice(node) ?? holdSentence(h, nowMs, holds?.stuck_transient_after_secs ?? 600, stage, node.drain_phase),
    },
    {
      title: 'Counted by',
      width: 250,
      render: (_, h) => {
        const terms = Object.entries(h.terms).filter(([, on]) => on).map(([term]) => term);
        return (
          <Tooltip title={`Gate terms: ${terms.join(', ') || 'none'}. Placement on this node: ${h.placement.replace('_', ' ')}.`}>
            <span>{holdGatesLabel(h)}</span>
          </Tooltip>
        );
      },
    },
  ];

  const tabItems = [
    {
      key: 'overview',
      label: 'Overview & Health',
      children: (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 16 }}>
          <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 380px), 1fr))', gap: 16 }}>
            <SectionPanel title="Node Metadata">
              <Descriptions size="small" column={{ xs: 1, sm: 2, md: 2, lg: 2, xl: 2, xxl: 2 }}>
                <Descriptions.Item label="ID" span={2}>
                  <Text code copyable>{node.id}</Text>
                </Descriptions.Item>
                <Descriptions.Item label="Address">
                  <span className="space-tabular">{node.address || '-'}</span>
                </Descriptions.Item>
                <Descriptions.Item label="Kubernetes node">{node.k8s_node_name || '-'}</Descriptions.Item>
                <Descriptions.Item label="Instance" span={2}>
                  {node.instance_id ? <Text code copyable>{node.instance_id}</Text> : '-'}
                </Descriptions.Item>
                <Descriptions.Item label="Managed by">{node.managed_by}</Descriptions.Item>
                <Descriptions.Item label="State">{node.state || 'registered'}</Descriptions.Item>
                <Descriptions.Item label="Scheduling" span={2}>
                  {node.scheduling_reason || node.scheduling_status || '-'}
                </Descriptions.Item>
                <Descriptions.Item label="Last heartbeat">
                  <span className="space-tabular">
                    {node.last_heartbeat ? new Date(node.last_heartbeat).toLocaleString() : '-'}
                  </span>
                </Descriptions.Item>
                <Descriptions.Item label="Status observed">
                  <span className="space-tabular">
                    {status ? `${new Date(status.observed_at).toLocaleString()}${status.stale ? ' (stale)' : ''}` : '-'}
                  </span>
                </Descriptions.Item>
                {cordoned !== null ? <Descriptions.Item label="Cordoned">{cordoned}</Descriptions.Item> : null}
                {node.node_group_id ? (
                  <Descriptions.Item label="Node group">
                    <Text code copyable>{node.node_group_id}</Text>
                  </Descriptions.Item>
                ) : null}
                {runtimeLines !== null ? (
                  <Descriptions.Item label="Runtime installations" span={2}>
                    {runtimeLines.length ? (
                      <Space orientation="vertical" size={0}>
                        {runtimeLines.map((line) => <Text key={line} className="space-mono" style={{ fontSize: 12 }}>{line}</Text>)}
                      </Space>
                    ) : <Text type="secondary">none reported</Text>}
                  </Descriptions.Item>
                ) : null}
              </Descriptions>
            </SectionPanel>

            <SectionPanel title="Occupancy">
              <Descriptions size="small" column={{ xs: 1, sm: 2, md: 2, lg: 2, xl: 2, xxl: 2 }}>
                <Descriptions.Item label="Active sandboxes">
                  <span className="space-tabular">{countLabel(counts?.sandboxes_active, countsFailed)}</span>
                </Descriptions.Item>
                <Descriptions.Item label="Node-local snapshots">
                  <span className="space-tabular">{countLabel(counts?.sandboxes_local_snapshots, countsFailed)}</span>
                </Descriptions.Item>
                <Descriptions.Item label="Network slots leased" span={2}>
                  <span className="space-tabular">
                    {slots ? `${slots.leased ?? '-'} of ${slots.total ?? '-'} (max ${slots.max_slots ?? '-'})` : '-'}
                  </span>
                </Descriptions.Item>
                <Descriptions.Item label="Slots ready / min">
                  <span className="space-tabular">
                    {slots ? `${slots.ready ?? '-'} / ${slots.min_ready ?? '-'}` : '-'}
                  </span>
                </Descriptions.Item>
                <Descriptions.Item label="Slots degraded">
                  <span className="space-tabular">{slots?.degraded ?? '-'}</span>
                </Descriptions.Item>
                <Descriptions.Item label="Slots quarantined">
                  <span className="space-tabular">{slots?.quarantined ?? '-'}</span>
                </Descriptions.Item>
              </Descriptions>
            </SectionPanel>
          </div>

          {hasHealth ? (
            <SectionPanel
              title="Services & node-ctl Reconciliations"
              extra={health ? (
                <Space size={8} wrap>
                  {!health.reachable ? (
                    <StatusPill tone="negative">unreachable</StatusPill>
                  ) : (
                    <StatusPill tone={health.healthy ? 'positive' : 'negative'}>
                      {health.healthy ? 'healthy' : 'unhealthy'}
                    </StatusPill>
                  )}
                  {status?.observed_at ? (
                    <Text type="secondary" className="space-tabular" style={{ fontSize: 12 }}>
                      as of {new Date(status.observed_at).toLocaleString()}{status.stale ? ' (stale)' : ''}
                    </Text>
                  ) : null}
                </Space>
              ) : null}
            >
              {!health ? <Text type="secondary">No status snapshot has been received from this node.</Text> : null}
              {health ? (
                <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
                  {health.error || (health.node_ctl && !health.node_ctl.reachable) ? (
                    <Space size={8} wrap>
                      {health.error ? <Text type="danger">{health.error}</Text> : null}
                      {health.node_ctl && !health.node_ctl.reachable ? (
                        <Text type="danger">node-ctl unreachable{health.node_ctl.error ? `: ${health.node_ctl.error}` : ''}</Text>
                      ) : null}
                    </Space>
                  ) : null}
                  {health.services.length ? (
                    <Space wrap size={6}>
                      {health.services.map((service) => (
                        <Tooltip key={service.name} title={service.error || 'reachable'}>
                          <span style={{ display: 'inline-flex' }}>
                            <StatusPill tone={service.reachable ? 'positive' : 'negative'}>{service.name}</StatusPill>
                          </span>
                        </Tooltip>
                      ))}
                    </Space>
                  ) : null}
                  <Table
                    className="compact-table"
                    size="small"
                    rowKey="name"
                    pagination={false}
                    scroll={{ x: 640 }}
                    dataSource={health.node_ctl?.reconciliations ?? []}
                    locale={{ emptyText: health.node_ctl ? 'No reconcilers reported' : 'node-ctl not reachable' }}
                    columns={[
                      { title: 'Reconciler', dataIndex: 'name' },
                      { title: 'Last success', dataIndex: 'last_success_at_unix_secs', render: formatUnix },
                      { title: 'Next due', dataIndex: 'next_due_at_unix_secs', render: formatUnix },
                      {
                        title: 'Seen (templates / sandboxes)',
                        render: (_, r) => <span className="space-tabular">{`${r.templates_seen} / ${r.sandboxes_seen}`}</span>,
                      },
                      {
                        title: 'Last error',
                        dataIndex: 'last_error',
                        render: (v: string) => (v ? <Text type="danger">{v}</Text> : '-'),
                      },
                    ]}
                  />
                </div>
              ) : null}
            </SectionPanel>
          ) : null}
        </div>
      ),
    },
    {
      key: 'drain',
      label: `Drain & Holds${holds && (activeHoldCount > 0 || holds.truncated) ? ` (${activeHoldLabel})` : ''}`,
      children: (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 16 }}>
          {refusal ? (
            <Alert
              type="error"
              showIcon
              closable={{ onClose: () => setRefusal(null) }}
              title={refusal.title}
              description={(
                <>
                  <ul style={{ margin: 0, paddingInlineStart: 20 }}>
                    {refusal.reasons.map((reason) => <li key={reason}>{reason}</li>)}
                  </ul>
                  {refusal.sandboxIds?.length ? (
                    <Space wrap size={4} style={{ marginTop: 8 }} data-testid="drain-refusal-sandboxes">
                      {refusal.sandboxIds.map((sandboxId) => (
                        <Link key={sandboxId} href={`/dashboard/sandboxes/${publicSandboxIdFromAny(sandboxId)}`}>
                          {publicSandboxIdFromAny(sandboxId)}
                        </Link>
                      ))}
                    </Space>
                  ) : null}
                  {refusal.counts ? (
                    <div style={{ marginTop: 8 }}>
                      <a href="#node-holds">See what holds this node</a>
                      {holds ? (
                        <Text>
                          {': '}the panel counts {holds.term_counts.active_resident} occupying and {holds.term_counts.drain_blocker} held for the node
                          {holds.truncated ? '' : `, ${terminateCounted} sandbox${terminateCounted === 1 ? '' : 'es'} in all`}
                          {holds.term_counts.active_resident === refusal.counts.active && holds.term_counts.drain_blocker === refusal.counts.blockers
                            ? ', as the refusal did.'
                            : `; the refusal counted ${refusal.counts.active} and ${refusal.counts.blockers}. They were read at different moments: Refresh to compare again.`}
                        </Text>
                      ) : null}
                    </div>
                  ) : null}
                </>
              )}
            />
          ) : null}

          {v2Drain ? (drain ? <DrainProgressPanel drain={drain} nowMs={nowMs} /> : <DrainProgressUnreadable />) : null}

          {previewable && (preview || previewError || previewing) ? (
            <DrainPreviewPanel preview={preview} failure={previewError} loading={previewing} failureReadiness={failedResult} />
          ) : null}

          {hasHealth ? (
            <>
              <div id="drain">
                <SectionPanel
                  title="Drain Status"
                  extra={loadedAtMs ? (
                    <Text type="secondary" className="space-tabular" style={{ fontSize: 12 }}>
                      updated {new Date(loadedAtMs).toLocaleTimeString()}, every {NODE_POLL_MS / 1000}s
                    </Text>
                  ) : null}
                >
                  <Descriptions size="small" column={{ xs: 1, sm: 2, md: 3 }}>
                    <Descriptions.Item label="Phase">
                      {node.drain_phase ? (
                        <StatusPill tone={drainPhaseTone(node.drain_phase)}>{node.drain_phase}</StatusPill>
                      ) : (
                        <Text type="secondary">not draining</Text>
                      )}
                    </Descriptions.Item>
                    {v2Drain || otherEngine ? (
                      <Descriptions.Item label="Engine">{otherEngine ?? 'v2'}</Descriptions.Item>
                    ) : (
                      <Descriptions.Item label="Mode">{node.drain_phase ? node.drain_mode ?? 'gentle' : '-'}</Descriptions.Item>
                    )}
                    <Descriptions.Item label="Started">
                      <span className="space-tabular">
                        {node.drain_started_at
                          ? `${new Date(node.drain_started_at).toLocaleString()}${elapsed !== null ? ` (${formatDuration(elapsed)} ago)` : ''}`
                          : '-'}
                      </span>
                    </Descriptions.Item>
                    <Descriptions.Item label="Last error">
                      {node.drain_last_error ? <Text type="danger">{node.drain_last_error}</Text> : '-'}
                    </Descriptions.Item>
                    <Descriptions.Item label="Heartbeat">
                      <Space size={4} wrap>
                        <span className="space-tabular">{beat.ageMs !== null ? `${formatDuration(beat.ageMs)} ago` : 'never'}</span>
                        {beat.state === 'stale' ? (
                          <Tooltip title={`No status publication within the node's window${beat.windowMs !== null ? ` of ${formatDuration(beat.windowMs)}` : ''}; the API reports this node's status as stale.`}>
                            <span style={{ display: 'inline-flex' }}><StatusPill tone="negative">stale</StatusPill></span>
                          </Tooltip>
                        ) : null}
                        {beat.state === 'no-status' && hasHealth ? <StatusPill tone="neutral">no status received</StatusPill> : null}
                      </Space>
                    </Descriptions.Item>
                    <Descriptions.Item label="Kubernetes Node">
                      {kubeNode === 'present' ? (
                        <span>present{node.cordoned ? ', cordoned' : ''}</span>
                      ) : kubeNode === 'absent' ? (
                        <Text type="secondary">not found</Text>
                      ) : kubeNode === 'unknown' ? (
                        <Tooltip title="The API reports a Kubernetes Node only while its node cache holds it, so a missing Node and a cache that has not listed yet look the same.">
                          <Text type="secondary">not reported</Text>
                        </Tooltip>
                      ) : (
                        <Text type="secondary">-</Text>
                      )}
                    </Descriptions.Item>
                    <Descriptions.Item label="Holding the node" span="filled">
                      {!holds ? (
                        <Text type="secondary">{holdsError ? 'not loaded' : 'loading'}</Text>
                      ) : heldByTerms ? (
                        <Space size={6} wrap>
                          {holdGroups.filter((group) => group.key !== 'not_counted').map((group) => (
                            <StatusPill key={group.key} tone="warning">
                              <span className="space-tabular">{group.title} {group.rows.length}</span>
                            </StatusPill>
                          ))}
                          <a href="#node-holds">what holds it</a>
                        </Space>
                      ) : (
                        <Text type="secondary">{nothingHolds}</Text>
                      )}
                    </Descriptions.Item>
                  </Descriptions>
                </SectionPanel>
              </div>

              <div id="node-holds">
                <SectionPanel
                  title="What holds this node"
                  extra={holds && residency ? (
                    <Space size={8} wrap>
                      <Tooltip title={residency.tooltip}>
                        <span style={{ display: 'inline-flex' }}><StatusPill tone="neutral">residency: {residency.label}</StatusPill></span>
                      </Tooltip>
                      <Text type="secondary" className="space-tabular" style={{ fontSize: 12 }}>
                        every {HISTORY_POLL_MS / 1000}s
                      </Text>
                      <Button size="small" icon={<IconRefresh size={14} stroke={1.75} />} onClick={() => void loadHolds()}>
                        Reload
                      </Button>
                    </Space>
                  ) : null}
                >
                  {holdsError ? (
                    <Alert
                      type={holds ? 'warning' : 'error'}
                      showIcon
                      title={holdsError.status === 404 && !holds ? 'This API does not list what holds a node' : `Could not load what holds this node: ${holdsError.message}`}
                      description={holds ? 'Showing them as last loaded.' : undefined}
                      action={<Button size="small" onClick={() => void loadHolds()}>Retry</Button>}
                      style={{ marginBottom: 12 }}
                    />
                  ) : null}
                  {!holds && !holdsError ? <Text type="secondary">Loading...</Text> : null}
                  {holds && !heldByTerms ? <Text type="secondary">{nothingHolds}</Text> : null}
                  {holds?.truncated ? (
                    <Text type="warning" style={{ display: 'block', marginTop: 4 }}>
                      Listing the first {holds.holds.length} of {holds.total}; the group counts in Drain Status cover only those.
                    </Text>
                  ) : null}
                  {holdGroups.map((group) => (
                    <div key={group.key} data-hold-group={group.key} style={{ marginTop: 14 }}>
                      <Space align="center" style={{ marginBottom: 6 }} wrap>
                        <Title level={5} style={{ margin: 0, fontSize: 13.5 }}>{group.title}</Title>
                        <StatusPill tone="neutral"><span className="space-tabular">{group.rows.length}</span></StatusPill>
                        {uploadAction && group.rows.some((h) => h.reason === 'local_only_snapshot') ? (
                          <Button
                            size="small"
                            danger
                            loading={busy === uploadAction.label}
                            disabled={!!busy}
                            onClick={() => runAction(uploadAction)}
                          >
                            {uploadAction.label}
                          </Button>
                        ) : null}
                      </Space>
                      <Table className="compact-table" size="small" rowKey="sandbox_id" pagination={false} scroll={{ x: 640 }} dataSource={group.rows} columns={holdColumns} />
                    </div>
                  ))}
                  <Collapse
                    ghost
                    size="small"
                    style={{ marginTop: 12 }}
                    items={[{
                      key: 'holds-caveat',
                      label: <Text type="secondary" style={{ fontSize: 12.5 }}>About drain and terminate hold gates</Text>,
                      children: (
                        <Text type="secondary" style={{ fontSize: 12.5 }}>
                          The sandboxes the drain and terminate gates count against this node, as the API reads them now. The drain also waits for the evacuations it has in flight, which only the cluster-controller knows; a sandbox an evacuation is moving still shows here, as evacuating. Whether the drain also waits on a row only terminate counts depends on the cluster-controller&apos;s termination-blocking gate, which the API does not report.
                        </Text>
                      ),
                    }]}
                  />
                </SectionPanel>
              </div>

              <SectionPanel title="Drain Audit History">
                {eventsError ? (
                  <Alert
                    type="warning"
                    showIcon
                    title={`Could not load the audit log: ${eventsError}`}
                    description={events ? 'Showing the history as last loaded.' : undefined}
                    action={<Button size="small" onClick={() => void loadEvents()}>Retry</Button>}
                    style={{ marginBottom: 12 }}
                  />
                ) : null}
                <Table
                  className="compact-table"
                  size="small"
                  rowKey="id"
                  loading={events === null && !eventsError}
                  dataSource={history}
                  pagination={false}
                  scroll={{ x: 680 }}
                  locale={{ emptyText: events === null ? 'Not loaded' : 'No actions on this node among the audit events read' }}
                  columns={[
                    {
                      title: 'When',
                      dataIndex: 'at',
                      width: 200,
                      render: (v: string) => (
                        <Tooltip title={v}>
                          <span className="space-tabular">{new Date(v).toLocaleString()}</span>
                        </Tooltip>
                      ),
                    },
                    {
                      title: 'Action',
                      dataIndex: 'action',
                      width: 220,
                      render: (v: string) => <StatusPill tone="neutral">{v}</StatusPill>,
                    },
                    {
                      title: 'Operator',
                      dataIndex: 'actor',
                      render: (v: string, e) => (e.actorUserId ? <Link href={`/dashboard/users/${e.actorUserId}`}>{v}</Link> : v),
                    },
                    {
                      title: 'Result',
                      dataIndex: 'statusCode',
                      width: 110,
                      render: (v: number, e) => (
                        <StatusPill tone={e.success ? 'positive' : 'negative'}>
                          <span className="space-tabular">{v}</span>
                        </StatusPill>
                      ),
                    },
                  ]}
                />
                {events && historyMayBeTruncated(events.length, AUDIT_EVENT_MAX_LIMIT) ? (
                  <Text type="warning" style={{ display: 'block', marginTop: 10, fontSize: 12.5 }}>
                    Only the newest {AUDIT_EVENT_MAX_LIMIT} recorded admin API requests were searched; older actions on this node may be missing.
                  </Text>
                ) : null}
                <Collapse
                  ghost
                  size="small"
                  style={{ marginTop: 6 }}
                  items={[{
                    key: 'audit-caveat',
                    label: <Text type="secondary" style={{ fontSize: 12.5 }}>About admin audit log coverage</Text>,
                    children: (
                      <Text type="secondary" style={{ fontSize: 12.5 }}>
                        From the admin audit log, which records admin API writes and their HTTP result, but not their body (a gentle and a forced drain look the same), and keeps them for a limited time. Phase changes the drain reconciler and the drained-node terminator make on their own are not recorded there.
                      </Text>
                    ),
                  }]}
                />
              </SectionPanel>
            </>
          ) : (
            <SectionPanel title="Drain & Holds">
              <Text type="secondary">Cluster nodes do not support worker drain workflows or hold gates.</Text>
            </SectionPanel>
          )}
        </div>
      ),
    },
    {
      key: 'sandboxes',
      label: 'Sandboxes',
      children: (
        <div id="node-sandboxes">
          <div className="space-filter-bar" style={{ justifyContent: 'space-between' }}>
            <Space wrap size={10}>
              <Select
                mode="multiple"
                allowClear
                aria-label="Lifecycle filter"
                placeholder="Any lifecycle"
                style={{ minWidth: 260 }}
                disabled={failedOnly}
                value={historyLifecycles}
                options={STORED_LIFECYCLE_FILTER_STATES.map((value) => ({ value, label: value }))}
                onChange={(values: string[]) => {
                  setHistoryLifecycles(values);
                  setCursor(undefined);
                }}
              />
              <Tooltip title={drainStartedAt ? `Failed sandboxes whose lifecycle changed since ${new Date(drainStartedAt).toLocaleString()}, when the drain started.` : 'The node is not draining.'}>
                <Space size={6}>
                  <Switch
                    size="small"
                    aria-label="Failed during this drain"
                    checked={failedOnly}
                    disabled={!drainStartedAt}
                    onChange={(on) => {
                      setFailedDuringDrain(on);
                      setCursor(undefined);
                    }}
                  />
                  <Text style={{ fontSize: 13 }}>Failed during this drain</Text>
                </Space>
              </Tooltip>
            </Space>
            <Space size={6}>
              <Button size="small" disabled={!cursor} onClick={() => setCursor(undefined)}>
                First page
              </Button>
              <Button size="small" icon={<IconRefresh size={14} stroke={1.75} />} onClick={() => void loadSandboxes()}>
                Reload
              </Button>
              <Button size="small" disabled={!page?.next_cursor} onClick={() => page?.next_cursor && setCursor(page.next_cursor)}>
                Next 100
              </Button>
            </Space>
          </div>

          {historyIgnored ? (
            <Alert
              type="warning"
              showIcon
              title="This API ignores the History's order, filters and paging: the list shows the node's first 100 sandboxes by id, unfiltered."
              style={{ marginBottom: 12 }}
            />
          ) : null}

          {pageError ? (
            <Alert
              type="error"
              showIcon
              title={`Could not load this node's sandboxes: ${pageError}`}
              action={<Button size="small" onClick={() => void loadSandboxes()}>Retry</Button>}
              style={{ marginBottom: 12 }}
            />
          ) : null}

          <SectionPanel noPadding>
            <Table
              className="compact-table"
              size="small"
              rowKey="id"
              loading={page === null && !pageError}
              dataSource={page?.sandboxes ?? []}
              pagination={false}
              scroll={{ x: 760 }}
              locale={{
                emptyText: pageError
                  ? 'Not loaded'
                  : historyLifecycles.length || failedOnly
                    ? 'No sandboxes match the filter'
                    : 'No sandboxes placed on this node',
              }}
              columns={[
                {
                  title: 'Sandbox',
                  dataIndex: 'id',
                  render: (sid: string) => (
                    <Link href={`/dashboard/sandboxes/${publicSandboxIdFromAny(sid)}`}>
                      <code>{publicSandboxIdFromAny(sid)}</code>
                    </Link>
                  ),
                },
                {
                  title: 'Lifecycle',
                  dataIndex: 'lifecycle',
                  width: 140,
                  render: (v: string) => <StatusPill tone="neutral">{v}</StatusPill>,
                },
                {
                  title: 'Changed',
                  dataIndex: 'lifecycle_changed_at',
                  width: 165,
                  render: (v: string | undefined) => (
                    v !== undefined && Number.isFinite(Date.parse(v))
                      ? (
                        <Tooltip title={new Date(v).toLocaleString()}>
                          <span className="space-tabular">{age(v)} ago</span>
                        </Tooltip>
                      )
                      : '-'
                  ),
                },
                {
                  title: 'Placement',
                  width: 160,
                  render: (_, row) => [
                    row.active_node_id === node.id ? 'active' : '',
                    row.target_node_id === node.id ? 'target' : '',
                  ].filter(Boolean).join(', ') || '-',
                },
              ]}
            />
          </SectionPanel>
        </div>
      ),
    },
  ];

  return (
    <div className="compact-table">
      <div style={{ marginBottom: 10 }}>
        <Link
          href="/dashboard/nodes"
          style={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: 6,
            fontSize: 13,
            color: 'var(--fg-secondary)',
            textDecoration: 'none',
          }}
        >
          <IconArrowLeft size={14} stroke={1.75} /> Nodes
        </Link>
      </div>

      <PageHeader
        title={node.name || node.address || node.id}
        meta={(
          <Space size={6} wrap>
            <StatusPill tone={roleTone(node.role)}>{node.role}</StatusPill>
            <StatusPill tone={node.scheduling_status === 'ready' ? 'positive' : 'neutral'}>
              {node.scheduling_status ?? 'unknown'}
            </StatusPill>
            {hasHealth ? (
              <StatusPill tone={beat.state === 'stale' ? 'negative' : beat.state === 'no-status' ? 'neutral' : 'positive'}>
                <span className="space-tabular">
                  {beat.state === 'stale'
                    ? 'stale heartbeat'
                    : beat.state === 'no-status'
                      ? 'no status'
                      : `heartbeat ${beat.ageMs !== null ? `${formatDuration(beat.ageMs)} ago` : 'live'}`}
                </span>
              </StatusPill>
            ) : null}
            {node.drain_phase ? (
              <StatusPill tone={drainPhaseTone(node.drain_phase)}>
                {node.drain_phase} · {v2Drain ? 'v2' : otherEngine ?? node.drain_mode ?? 'gentle'}
              </StatusPill>
            ) : null}
            {node.cordoned ? <StatusPill tone="warning">cordoned</StatusPill> : null}
          </Space>
        )}
        actions={(
          <>
            {actions.map((item) => (
              <Button
                key={item.label}
                danger={item.dangerous}
                loading={busy === item.label}
                disabled={!!busy}
                onClick={() => runAction(item)}
              >
                {item.label}
              </Button>
            ))}
            {previewable ? (
              <Tooltip title={PREVIEW_TOOLTIP}>
                <Button icon={<IconEye size={16} stroke={1.75} />} loading={previewing} onClick={runPreview}>
                  Check v2 drain readiness
                </Button>
              </Tooltip>
            ) : null}
            <Tooltip title="Refresh node">
              <Button
                shape="circle"
                icon={<IconRefresh size={16} stroke={1.75} />}
                onClick={refreshAll}
                disabled={!!busy}
                aria-label="Refresh node"
              />
            </Tooltip>
          </>
        )}
      />

      {refreshError ? (
        <Alert
          type="warning"
          showIcon
          title={`Could not refresh the node: ${refreshError}`}
          description={`Showing the node as loaded ${loadedAtMs ? `at ${new Date(loadedAtMs).toLocaleString()}` : 'earlier'}; it may be stale.`}
          action={<Button size="small" onClick={refreshAll} disabled={!!busy}>Retry</Button>}
          style={{ marginBottom: 16 }}
        />
      ) : null}

      <div className="space-metric-strip">
        <MetricCard
          label="Role & Scheduling"
          value={node.scheduling_status ?? 'unknown'}
          tone={node.scheduling_status === 'ready' ? 'positive' : 'neutral'}
          meta={`${node.role} · ${node.managed_by}${node.cordoned ? ' · cordoned' : ''}`}
          icon={<IconServer size={16} stroke={1.75} />}
          onClick={() => setTab('overview')}
        />
        <MetricCard
          label="Active Holds"
          value={hasHealth ? (holdsError ? (holds ? 'Stale' : 'Unavailable') : holds ? activeHoldLabel : '...') : '-'}
          tone={hasHealth && holdsError ? 'warning' : activeHoldCount > 0 || holds?.truncated ? 'warning' : 'neutral'}
          meta={
            !hasHealth
              ? 'Not applicable'
              : holdsError
                ? (holds ? 'Hold refresh failed · open Drain tab' : 'Could not load hold gates')
                : holds
                  ? (heldByTerms ? 'Blocking drain or terminate' : 'No active holds')
                  : 'Checking hold gates'
          }
          icon={<IconShieldLock size={16} stroke={1.75} />}
          onClick={() => setTab('drain')}
        />
        <MetricCard
          label="Occupancy Slots"
          value={slots ? `${slots.leased ?? '-'} / ${slots.total ?? '-'}` : countLabel(counts?.sandboxes_active, countsFailed)}
          tone={unhealthySlots > 0 ? 'warning' : 'neutral'}
          meta={`Active: ${countLabel(counts?.sandboxes_active, countsFailed)} · Local snaps: ${countLabel(counts?.sandboxes_local_snapshots, countsFailed)}`}
          icon={<IconCpu size={16} stroke={1.75} />}
          onClick={() => setTab('sandboxes')}
        />
        <MetricCard
          label="Drain State"
          value={node.drain_phase ? node.drain_phase : 'Active'}
          tone={node.drain_phase === 'terminating' ? 'negative' : node.drain_phase ? 'warning' : 'positive'}
          meta={node.drain_phase ? (v2Drain ? 'v2 engine' : otherEngine ?? `${node.drain_mode ?? 'gentle'} mode`) : 'Not draining'}
          icon={<IconActivity size={16} stroke={1.75} />}
          onClick={() => setTab('drain')}
        />
      </div>

      {terminateRefused ? (
        <Alert
          type="warning"
          showIcon
          title={terminateRefused.title}
          description={terminateRefused.reasons.map((reason) => <div key={reason}>{reason}</div>)}
          style={{ marginBottom: 16 }}
        />
      ) : null}

      <Tabs
        activeKey={activeTab}
        onChange={(key) => setTab(key as NodeDetailTab)}
        items={tabItems}
      />

      <TypedConfirmModal
        open={typedAction !== null}
        title={typedAction ? `${typedAction.label} ${node.name ?? node.id}?` : ''}
        explanation={typedAction?.confirm ?? ''}
        phrase={confirmationPhrase(node)}
        okText={typedAction?.label ?? 'OK'}
        onCancel={() => setTypedAction(null)}
        ready={!typedAction?.hold || (holdSeconds !== null && holdLengthens === null)}
        onConfirm={async () => {
          if (!typedAction) return;
          if (typedSeen && closesOnDrainChange(typedAction, typedSeen, drainSeen({ drain_engine: node.drain_engine, drain_phase: node.drain_phase, drain }))) {
            message.warning(DRAIN_CHANGED);
            setTypedAction(null);
            return;
          }
          if (typedAction.hold) {
            if (holdSeconds === null) return;
            await send({ ...typedAction, body: v2DrainBodyFor(typedAction.hold, holdSeconds) });
          } else {
            await send(typedAction);
          }
          setTypedAction(null);
        }}
      >
        {typedAction?.hold ? (
          <HoldPicker
            shorten={typedAction.hold === 'shorten'}
            startedAt={node.drain_started_at}
            currentDeadline={drain ? drain.deadline : undefined}
            nowMs={nowMs}
            choice={holdChoice}
            custom={holdCustom}
            onChange={(choice, custom) => {
              setHoldChoice(choice);
              setHoldCustom(custom);
            }}
          />
        ) : null}
      </TypedConfirmModal>
    </div>
  );
}

import { useEffect, useRef, useState } from 'react';
import { Link, useParams } from 'wouter';
import { Alert, App, Button, Card, Collapse, Descriptions, Input, Result, Select, Space, Switch, Table, Tag, Tooltip, Typography, type TableColumnsType } from 'antd';
import { ArrowLeftOutlined, EyeOutlined, ReloadOutlined } from '@ant-design/icons';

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
  historyMayBeTruncated,
  holdGatesLabel,
  holdSandboxFilter,
  holdSentence,
  kubeNodePresence,
  liveness,
  nodeGone as isNodeGone,
  residencyLabel,
  terminateRefusal,
  unlistedReasons,
  type ActionRefusal,
  type AuditEventRow,
  type HoldKind,
  type NodeHold,
  type NodeHoldsResponse,
} from '@/lib/node-drain';
import { TypedConfirmModal } from '@/components/typed-confirm-modal';
import { DrainPreviewPanel } from '@/components/drain-preview';
import { DrainProgressPanel, DrainProgressUnreadable, HoldPicker } from '@/components/drain-progress';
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

const { Title, Text } = Typography;

// `GET /v1/nodes/{id}/sandboxes?order=lifecycle_changed_desc`: every row that
// names the node, newest lifecycle change first. An API without these
// parameters ignores them and answers its first page by id, with
// `next_after` and no `next_cursor` or change times.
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
  return secs ? new Date(secs * 1000).toLocaleString() : '—';
}

// The node is re-read every NODE_POLL_MS while the tab is visible, so a drain
// can be followed without Refresh. What holds the node, its sandboxes and the
// audit log are larger reads and follow every HISTORY_POLL_MS; the sandbox
// counts run a counting query and follow every COUNTS_POLL_MS, like the nodes
// list's occupancy.
//
// Every read gives up after READ_TIMEOUT_MS, the sandbox page's bound
// (`SANDBOX_READ_TIMEOUT_MS`), and then fails like any other: before the
// first load the page shows the error with Retry, and after it the page keeps
// the last node and says the refresh failed. Without the bound, a read that
// gets no answer would hold that kind's later reads, and the reload an action
// waits on, for ever.
const NODE_POLL_MS = 5_000;
const HISTORY_POLL_MS = 15_000;
const COUNTS_POLL_MS = 30_000;
const READ_TIMEOUT_MS = 30_000;
const HOLDS_PAGE_SIZE = 10;

type ReadMode = 'poll' | 'next';

// Filtering temporarily controls disclosure. Keep the operator's own choice
// across searches and polls, and mount a fresh first page for each query.
function HoldKindRows({ kind, initiallyOpen, columns, search, truncated }: {
  kind: HoldKind;
  initiallyOpen: boolean;
  columns: TableColumnsType<NodeHold>;
  search: string;
  truncated: boolean;
}) {
  const [expanded, setExpanded] = useState(initiallyOpen);
  const matches = holdSandboxFilter(search);
  const rows = matches ? kind.rows.filter(matches) : kind.rows;
  const open = matches ? rows.length > 0 : expanded;
  const count = matches ? `${rows.length} of ${kind.rows.length}${truncated ? ' listed' : ''}` : kind.rows.length;
  return (
    <details data-hold-kind={kind.reason} open={open}>
      <summary aria-disabled={!!matches} onClick={(event) => {
        event.preventDefault();
        if (!matches) setExpanded(!expanded);
      }}>
        <span className="hold-kind">
          <Text strong>{kind.reason.replaceAll('_', ' ')} · {count}</Text>
          <span>{kind.explanation}</span>
          <Text type="secondary">Age {kind.age}</Text>
          <Text type="secondary">Counted by {kind.gates}</Text>
        </span>
      </summary>
      {open ? (
        <Table
          key={search}
          size="small"
          rowKey="sandbox_id"
          dataSource={rows}
          columns={columns}
          scroll={{ x: 860 }}
          pagination={{ pageSize: HOLDS_PAGE_SIZE, showSizeChanger: false, hideOnSinglePage: true }}
        />
      ) : null}
    </details>
  );
}

export default function NodeDetailPage() {
  const { message, modal } = App.useApp();
  const { id } = useParams<{ id: string }>();
  const { substrate } = useAuth();
  const [node, setNode] = useState<AdminNodeResponse | null>(null);
  const [page, setPage] = useState<NodeSandboxPage | null>(null);
  const [pageError, setPageError] = useState<string | null>(null);
  const [cursor, setCursor] = useState<string | undefined>();
  // Each kind of read runs one at a time (`serialReads`): a poll tick skips
  // while that kind's read is pending, and Refresh, Retry and the reload after
  // an action wait for it and then read. The counters drop answers that a
  // later event supersedes: an `id` change for every kind, a cursor change for
  // the sandbox page, and an action starting for the node and its counts, so a
  // read that began before the action cannot land after it.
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
  // Set once a node read fails with 403 or 404: the page then shows "Node not
  // found" or the access error, and the interval stops reading.
  const nodeGone = useRef(false);
  // Set once the holds read answers 403 or 404 (an API without the route
  // answers 404): the panel says so and its poll stops.
  const holdsGone = useRef(false);
  const [loadedAtMs, setLoadedAtMs] = useState<number | null>(null);
  // `error` replaces the page; `refreshError` keeps the last loaded node.
  const [error, setError] = useState<{ status: number | null; message: string } | null>(null);
  const [refreshError, setRefreshError] = useState<string | null>(null);
  const [counts, setCounts] = useState<NodeCounts | null>(null);
  const [countsFailed, setCountsFailed] = useState(false);
  const [busy, setBusy] = useState<string | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());
  // The action waiting on a typed confirmation, and the last refused one.
  const [typedAction, setTypedAction] = useState<NodeAction | null>(null);
  // The node's drain when the typed dialog opened: a confirm after it
  // changed closes the dialog instead.
  const [typedSeen, setTypedSeen] = useState<DrainSeen | null>(null);
  // The hold a v2 drain's start or shorten asks for: a preset's seconds, or
  // `custom` with the typed text.
  const [holdChoice, setHoldChoice] = useState<number | 'custom'>(HOLD_PRESETS[1].seconds);
  const [holdCustom, setHoldCustom] = useState('');
  const [refusal, setRefusal] = useState<(ActionRefusal & { sandboxIds?: string[] }) | null>(null);
  const [events, setEvents] = useState<AuditEventRow[] | null>(null);
  const [eventsError, setEventsError] = useState<string | null>(null);
  const [holds, setHolds] = useState<NodeHoldsResponse | null>(null);
  const [holdSearch, setHoldSearch] = useState('');
  const [holdsError, setHoldsError] = useState<{ status: number | null; message: string } | null>(null);
  // The history's filters: lifecycles, and failed since the drain started.
  const [historyLifecycles, setHistoryLifecycles] = useState<string[]>([]);
  const [failedDuringDrain, setFailedDuringDrain] = useState(false);
  const busyRef = useRef(false);
  // The last v2 drain preview of this node, which only the operator asks for.
  const [preview, setPreview] = useState<DrainPreview | null>(null);
  const [previewError, setPreviewError] = useState<PreviewFailure | null>(null);
  const [previewing, setPreviewing] = useState(false);
  const [failedResult, setFailedResult] = useState<Readiness | null>(null);
  const previewRequest = useRef(0);

  // A poll tick skips while a read of the same kind is pending; any other
  // read waits for it.
  const read = (reads: SerialReads, mode: ReadMode, run: () => Promise<void>) =>
    mode === 'poll' ? reads.poll(run) : reads.next(run);
  const get = <T,>(path: string) => withTimeout(READ_TIMEOUT_MS, (signal) => adminApi.get<T>(path, { signal }));

  // Health comes from the node response's own status snapshot, so it is
  // always shown with that snapshot's time, never with a newer read's. The
  // node read is metadata-only; sandbox counts run a counting query and are
  // a separate best-effort read (`loadCounts`).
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
        // The API could not count the node: like a failed read, the last
        // counts stay and are marked stale.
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

  // The history's query: every row that names the node, newest lifecycle
  // change first, narrowed by its filters. "Failed during this drain" is the
  // failed rows whose lifecycle changed since the drain started; it replaces
  // the lifecycle filter while it is on.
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

  // A poll keeps the rows on screen until its answer lands.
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

  // The audit log has no node filter: read its newest page and keep this
  // node's actions. A failed read leaves the rest of the page in place.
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

  // What the gates count against the node. A 403 or 404 stops the poll: the
  // operator may not see the node, it is gone, or the API predates the route.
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

  // The poll, and the reload after an action, read the page of sandboxes the
  // operator is on, with the filters on screen. Set from an effect, since a
  // ref must not be written during render.
  const pollSandboxesRef = useRef(() => {});
  const reloadSandboxesRef = useRef(() => {});
  useEffect(() => {
    pollSandboxesRef.current = () => void loadSandboxes(cursor, 'poll');
    reloadSandboxesRef.current = () => void loadSandboxes(cursor);
  }, [id, cursor, historyKey]);

  // Ending or restarting the drain clears "Failed during this drain" and the
  // History's paging.
  useEffect(() => {
    setFailedDuringDrain(false);
    setCursor(undefined);
  }, [drainStartedAt]);

  // Only worker and builder nodes show the holds panel, so only theirs are
  // read: once the node's role is known, and on every poll after.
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
    setHoldSearch('');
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
    // One tick a second keeps the ages current; the reads run on their own
    // periods, skip a hidden tab, stop once the node is gone or not ours to
    // see, and wait while an action is in flight (it reloads everything when
    // it ends).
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
    // A tab shown again reads the node at once rather than at the next period.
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

  // Sends the action and reloads. Resolves once the reload settles, so a
  // typed confirmation stays open (and its OK busy) until then.
  const send = async (item: NodeAction) => {
    setBusy(item.label);
    busyRef.current = true;
    setRefusal(null);
    // Earlier reads describe the node before this action: drop them.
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
      // A hold body names no engine: refused on a node with no drain left,
      // the drain it was for has ended.
      const holdOnly = item.hold === 'shorten' || (v2 && !item.hold && !(item.body as { engine?: unknown }).engine);
      const refused = item.action === 'terminate'
        ? terminateRefusal(err)
        : v2 ? (holdOnly ? v2HoldRefusal(err) : null) ?? v2DrainRefusal(err) : null;
      if (refused) {
        setRefusal(refused);
        message.error(refused.title);
      } else {
        message.error(err?.message || `${item.label} failed`);
      }
    } finally {
      // Some actions commit and then report an error: always reload, and
      // keep the actions disabled until that read settles. The History reads
      // the page and filters on screen now, not the ones at the click.
      reloadSandboxesRef.current();
      void loadCounts();
      if (holdsShown.current) void loadHolds();
      void loadEvents();
      await loadNode();
      busyRef.current = false;
      setBusy(null);
    }
  };

  // Read-only on the node, so it asks no confirmation and leaves the node's
  // own reads alone.
  const runPreview = () => {
    const request = ++previewRequest.current;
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
            {error.status !== 404 ? <Button type="primary" icon={<ReloadOutlined />} onClick={refreshAll}>Retry</Button> : null}
            <Link href="/dashboard/nodes"><ArrowLeftOutlined /> Nodes</Link>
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
  // Only a worker's node-api serves a drain preview.
  const previewable = node.role === 'worker';
  // A v2 drain, its cancel included, which has no phase, and its progress
  // as the panel can read it; an engine this console doesn't know is named.
  const v2Drain = isV2Drain(node);
  const drain = v2Drain ? readDrain(node.drain) : null;
  const otherEngine = unknownEngine(node);
  // The cluster controller's refusal of the last `:terminate`, which
  // returned the node to drained.
  const terminateRefused = controllerTerminateRefusal(node);
  // The hold a v2 start or shorten would send; null while the custom value
  // isn't one.
  const holdSeconds = holdChoice === 'custom' ? parseHoldSeconds(holdCustom) : holdChoice;
  // A shorten that would end the drain later, which the API refuses.
  // Without a readable drain the deadline isn't known, and the API decides.
  const holdLengthens = typedAction?.hold === 'shorten' && holdSeconds !== null && drain
    ? shortenLengthens(holdDeadlineMs(holdSeconds, node.drain_started_at, true, nowMs), drain.deadline)
    : null;
  const cordoned = cordonedText(node.cordoned);
  const runtimeLines = runtimeInstallationLines(node.runtime_installations);
  const live = liveness(node, nowMs);
  const heartbeatHint = {
    live: 'The latest status observation was reachable and is still fresh.',
    stale: 'There is no fresh status. The age is time since the last observation or heartbeat.',
    unreachable: 'The last attempt to reach the node failed. It may have stopped answering earlier.',
    never: 'No status or heartbeat has been received from this node.',
  }[live.state];
  const summaryCount = (value: number | null | undefined, label: string) => value == null
    ? `${label}: ${countsFailed ? 'unavailable' : '—'}`
    : `${value} ${label}${countsFailed ? ' (stale)' : ''}`;
  const unhealthySlots = slots?.degraded != null && slots.quarantined != null ? slots.degraded + slots.quarantined : null;
  const elapsed = drainElapsedMs(node, nowMs);
  const kubeNode = kubeNodePresence(node);
  const gone = isNodeGone(node, live);
  const presence = (
    <Tooltip title={kubeNode === 'unknown' ? 'The API has not reported whether this Kubernetes Node exists.'
      : kubeNode === 'absent' && !gone ? "This node's last status is still fresh, so it is not treated as gone. The Kubernetes Node may have just been removed, or the API's Node cache may be behind."
        : node.k8s_node_name}>
      <Text type={gone ? 'warning' : kubeNode === 'absent' ? 'secondary' : undefined}>
        Kubernetes Node: {kubeNode === 'absent' ? 'not found' : kubeNode === 'present' ? 'present' : kubeNode === 'unknown' ? 'not reported' : '—'}
      </Text>
    </Tooltip>
  );
  const history = events ? drainHistory(events, node.id) : [];
  const actions = nodeActions(node, substrate);
  const uploadAction = actions.find((item) => item.action === 'force-upload-local-snapshots');
  const stage = drainStage(node);
  const holdGroups = holds ? groupHolds(holds.holds, stage, nowMs) : [];
  const needsYou = holdGroups.find((g) => g.key === 'needs_you')?.rows.length ?? 0;
  const countedHolds = holdGroups.reduce((total, g) => total + (g.key === 'not_counted' ? 0 : g.rows.length), 0);
  const residency = holds ? residencyLabel(holds.residency_evidence) : null;
  const terminateCounted = holds?.holds.filter((h) => h.counted_by.terminate).length ?? 0;
  // Whether any term counts a row: the rows listed but not counted do not
  // hold the node.
  const heldByTerms = holds ? holds.term_counts.resident + holds.term_counts.drain_blocker + holds.term_counts.active_resident > 0 : false;
  const nothingHolds = 'Nothing holds this node: no sandbox the drain or terminate counts.';
  const age = (at: string) => Number.isFinite(Date.parse(at)) ? formatDuration(nowMs - Date.parse(at)) : 'unknown';
  // Keep upload beside local snapshots when available, and in the action
  // bar when the API doesn't list them. Never offer two identical buttons.
  const uploadGroup = uploadAction && holdGroups.find((g) => g.rows.some((h) => h.reason === 'local_only_snapshot'));
  const failing = health?.node_ctl?.reconciliations?.filter((r) => r.last_error) ?? [];
  const emptyHolds = holds && !holdsError && !heldByTerms && !holds.total && !holds.truncated;
  const gatesHelp = 'The sandboxes the drain and terminate gates count against this node, as the API reads them now. The drain also waits for the evacuations it has in flight, which only the cluster-controller knows; a sandbox an evacuation is moving still shows here, as evacuating. Whether the drain also waits on a row only terminate counts depends on the cluster-controller’s termination-blocking gate, which the API does not report.';
  // An API without the History's parameters answers no `next_cursor`.
  const historyIgnored = page !== null && !('next_cursor' in page);
  const notice = holdNotice(node);
  const whyColumn = (urgent: boolean): TableColumnsType<NodeHold> => notice ? [] : [{
    title: 'Why',
    render: (_, h) => {
      const why = <span data-hold-why>{holdSentence(h, nowMs, holds?.stuck_transient_after_secs ?? 600, stage, node.drain_phase)}</span>;
      return urgent ? why : <details><summary>Why</summary>{why}</details>;
    },
  }];
  const holdColumns = (urgent: boolean): TableColumnsType<NodeHold> => [
    {
      title: 'Sandbox', dataIndex: 'sandbox_id', width: 380,
      render: (sid: string) => <Link href={`/dashboard/sandboxes/${publicSandboxIdFromAny(sid)}`}><code>{publicSandboxIdFromAny(sid)}</code></Link>,
    },
    {
      title: 'Lifecycle', width: 190,
      render: (_, h) => (
        <Space size={4}>
          <Tag>{h.lifecycle}</Tag>
          <Tooltip title={`changed ${new Date(h.lifecycle_changed_at).toLocaleString()}`}><Text type="secondary">{age(h.lifecycle_changed_at)}</Text></Tooltip>
        </Space>
      ),
    },
    ...whyColumn(urgent),
    {
      title: 'Counted by', width: 250,
      render: (_, h) => {
        const terms = Object.entries(h.terms).filter(([, on]) => on).map(([term]) => term);
        return <Tooltip title={`Gate terms: ${terms.join(', ') || 'none'}. Placement on this node: ${h.placement.replace('_', ' ')}.`}>{holdGatesLabel(h)}</Tooltip>;
      },
    },
  ];

  return (
    <Space orientation="vertical" size={12} style={{ width: '100%' }} className="node-page">
      <style>{`
        .node-page summary { cursor: pointer; }
        .node-page summary:not([aria-disabled="true"]):hover { text-decoration: underline; }
        .node-page summary[aria-disabled="true"] { cursor: default; }
        .node-stats { display: grid; gap: 12px; grid-template-columns: repeat(3, minmax(0, 1fr)); overflow-wrap: anywhere; }
        @media (max-width: 840px) { .node-stats { grid-template-columns: repeat(auto-fit, minmax(145px, 1fr)); } }
        @media (min-width: 1370px) { .node-stats { grid-template-columns: 0.75fr 1.25fr 1fr 1fr 1.1fr 1fr; } }
        .node-stats > div { display: flex; flex-direction: column; align-items: start; gap: 4px; }
        .node-stats strong { font-size: 17px; font-variant-numeric: tabular-nums; }
        .node-page [data-hold-kind] > summary { padding-block: 6px; }
        .hold-kind { display: inline-grid; vertical-align: top; width: calc(100% - 24px); gap: 12px;
          grid-template-columns: minmax(165px, 1fr) 2fr 1fr 1.2fr; overflow-wrap: anywhere; }
        @media (max-width: 1060px) { .hold-kind { grid-template-columns: 1fr 1fr; gap: 4px; } }
        @media (max-width: 700px) { .hold-kind { grid-template-columns: 1fr; } }
      `}</style>
      <Space align="center" style={{ width: '100%', justifyContent: 'space-between' }} wrap>
        <Space align="center" wrap>
          <Link href="/dashboard/nodes"><ArrowLeftOutlined /> Nodes</Link>
          <Title level={3} style={{ margin: 0, overflowWrap: 'anywhere' }}>{node.name || node.address || node.id}</Title>
          <Tag>{node.role}</Tag>
          <Tag color={node.scheduling_status === 'ready' && live.state === 'live' ? 'green' : 'default'}>{node.scheduling_status ?? 'unknown'}</Tag>
        </Space>
        <Space wrap>
          {previewable ? (
            <Tooltip title={PREVIEW_TOOLTIP}>
              <Button icon={<EyeOutlined />} loading={previewing} onClick={runPreview}>Check v2 drain readiness</Button>
            </Tooltip>
          ) : null}
          <Button icon={<ReloadOutlined />} onClick={refreshAll} disabled={!!busy}>Refresh</Button>
        </Space>
      </Space>

      <Space wrap size={18}>
        {node.address ? <Text>{node.address}</Text> : null}
        {!hasHealth && kubeNode !== 'none' ? presence : null}
        {!hasHealth ? (
          <>
            <Text type={node.drain_phase ? 'warning' : undefined}>Phase {node.drain_phase ?? 'not draining'}</Text>
            {v2Drain || otherEngine ? <Text>Engine {otherEngine ?? 'v2'}</Text>
              : node.drain_phase ? <Text>Mode {node.drain_mode ?? 'gentle'}</Text> : null}
            {cordoned !== null ? <Text type={node.cordoned ? 'warning' : 'secondary'}>{node.cordoned ? 'cordoned' : 'not cordoned'}</Text> : null}
          </>
        ) : null}
        {node.instance_id ? <Text copyable>{node.instance_id}</Text> : null}
        {node.node_group_id ? <Text type="secondary">Group {node.node_group_id}</Text> : null}
        {loadedAtMs ? <Text type="secondary">updated {new Date(loadedAtMs).toLocaleTimeString()}, every {NODE_POLL_MS / 1000} s</Text> : null}
      </Space>

      {refreshError ? (
        <Alert
          type="warning"
          showIcon
          title={`Could not refresh the node: ${refreshError}`}
          description={`Showing the node as loaded ${loadedAtMs ? `at ${new Date(loadedAtMs).toLocaleString()}` : 'earlier'}; it may be stale.`}
          action={<Button size="small" onClick={refreshAll} disabled={!!busy}>Retry</Button>}
        />
      ) : null}

      {hasHealth ? (
        <section id="drain" aria-label="Node summary">
          <Card size="small">
            <div className="node-stats">
              <div>
                <Text type="secondary">Heartbeat</Text>
                <Tooltip title={heartbeatHint}>
                  <Text strong type={live.state === 'live' ? 'success' : 'danger'}>
                    {live.state === 'never' ? 'never reported' : live.state}
                  </Text>
                </Tooltip>
                <Text>{live.state === 'unreachable' ? `failed ≥ ${formatDuration(live.atLeastMs)} ago`
                  : live.state === 'stale' ? `${formatDuration(live.silentMs)} ago`
                    : live.state === 'live' ? `${formatDuration(Math.max(0, nowMs - live.observedAtMs))} ago` : 'never'}</Text>
              </div>
              <div>
                <Text type="secondary">Health</Text>
                <Text strong type={health && (!health.reachable || !health.healthy) ? 'danger' : undefined}>
                  {!health ? 'not reported' : !health.reachable ? 'unreachable' : !health.healthy ? 'unhealthy' : live.state === 'live' ? 'healthy' : 'last healthy'}
                </Text>
                {presence}
                {cordoned !== null ? <Text type={node.cordoned ? 'warning' : 'secondary'}>{node.cordoned ? 'cordoned' : 'not cordoned'}</Text> : null}
              </div>
              <div>
                <Text type="secondary">Sandboxes</Text>
                <Text strong>{summaryCount(counts?.sandboxes_active, 'active')}</Text>
                <Text>{summaryCount(counts?.sandboxes_local_snapshots, 'local snapshots')}</Text>
              </div>
              <div>
                <Text type="secondary">Network slots</Text>
                <Text strong>{slots?.leased ?? '—'} / {slots?.total ?? '—'} leased</Text>
                <Tooltip title={`Ready ${slots?.ready ?? '—'} (min ${slots?.min_ready ?? '—'}, max ${slots?.max_slots ?? '—'}), degraded ${slots?.degraded ?? '—'}, quarantined ${slots?.quarantined ?? '—'}`}>
                  <Text type={unhealthySlots ? 'danger' : undefined}>{unhealthySlots ?? '—'} unhealthy</Text>
                </Tooltip>
              </div>
              <div>
                <Text type="secondary">Drain</Text>
                <div>Phase <Text strong type={node.drain_phase ? 'warning' : undefined}>{node.drain_phase ?? 'not draining'}</Text></div>
                {v2Drain && !node.drain_phase ? <Text type="warning">cancelling on the node</Text> : null}
                {v2Drain || otherEngine ? <span>Engine {otherEngine ?? 'v2'}</span>
                  : node.drain_phase ? <span>Mode {node.drain_mode ?? 'gentle'}</span> : null}
                {node.drain_started_at ? (
                  <Tooltip title={new Date(node.drain_started_at).toLocaleString()}>
                    <span>Started {elapsed !== null ? `${formatDuration(elapsed)} ago` : node.drain_started_at}</span>
                  </Tooltip>
                ) : null}
              </div>
              <div>
                <Text type="secondary">Holding the node</Text>
                {!holds ? <Text>{holdsError ? 'not loaded' : 'loading'}</Text> : heldByTerms ? (
                  <>
                    <Text strong>{countedHolds} counted{holds.truncated ? ' in partial list' : ''}</Text>
                    {needsYou ? <Text type="danger">Needs you · {needsYou}</Text> : null}
                    <a href="#node-holds">what holds it</a>
                  </>
                ) : <Text>Nothing holds this node</Text>}
                {holds && holdsError ? <Text type="warning">Last read failed</Text> : null}
              </div>
            </div>
          </Card>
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
                          {' '}— the panel counts {holds.term_counts.active_resident} occupying and {holds.term_counts.drain_blocker} held for the node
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
              style={{ marginBottom: 12 }}
            />
          ) : null}
          {terminateRefused ? (
            <Alert
              type="warning"
              showIcon
              title={terminateRefused.title}
              description={terminateRefused.reasons.map((reason) => <div key={reason}>{reason}</div>)}
              style={{ marginBottom: 16 }}
            />
          ) : null}
          {node.drain_last_error && !terminateRefused ? <div><Text type="danger">Last error: {node.drain_last_error}</Text></div> : null}
          {status?.error || health?.error ? <div><Text type="danger">Node status: {status?.error || health?.error}</Text></div> : null}
          {health?.node_ctl && !health.node_ctl.reachable ? <Text type="danger">node-ctl unreachable{health.node_ctl.error ? `: ${health.node_ctl.error}` : ''}</Text> : null}
          {failing.length ? <div><Text type="danger">Reconciler errors: {failing.map((r) => r.name).join(', ')}</Text></div> : null}
          <Space wrap style={{ marginTop: 12 }}>
            {actions.filter((item) => item !== uploadAction || !uploadGroup).map((item) => (
              <Button key={item.label} danger={item.dangerous} loading={busy === item.label} disabled={!!busy} onClick={() => runAction(item)}>
                {item.label}
              </Button>
            ))}
          </Space>
        </section>
      ) : null}

      {v2Drain ? (drain ? <DrainProgressPanel drain={drain} nowMs={nowMs} /> : <DrainProgressUnreadable />) : null}

      {previewable && (preview || previewError || previewing) ? (
        <DrainPreviewPanel preview={preview} failure={previewError} loading={previewing} failureReadiness={failedResult} />
      ) : null}

      {hasHealth ? (
        <Card
          size="small"
          title={emptyHolds ? <Tooltip title={`${nothingHolds} ${gatesHelp}`}><span>Nothing holds this node</span></Tooltip> : 'What holds this node'}
          styles={emptyHolds ? { body: { display: 'none' } } : undefined}
          id="node-holds"
          extra={holds && residency ? (
            <Space size={8} wrap>
              <Tooltip title={residency.tooltip}><Tag>residency: {residency.label}</Tag></Tooltip>
              <Text type="secondary">every {HISTORY_POLL_MS / 1000} s</Text>
              <Button size="small" icon={<ReloadOutlined />} onClick={() => void loadHolds()}>Reload</Button>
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
              style={{ marginBottom: 8 }}
            />
          ) : null}
          {!holds && !holdsError ? <Text type="secondary">Loading</Text> : null}
          {holds && !heldByTerms && !emptyHolds ? <Text type="secondary">{nothingHolds}</Text> : null}
          {notice && holds?.total ? <div data-hold-why>{notice}</div> : null}
          {holds?.truncated ? (
            <div>
              <Text type="warning">
                Listing the first {holds.holds.length} of {holds.total}. Group and reason counts, age ranges, the filter and the summary’s counted and Needs you numbers cover only the listed rows.
              </Text>
              {unlistedReasons(holds).map(({ reason, missing }) => (
                <div key={reason}>{reason.replaceAll('_', ' ')}: {missing} not listed</div>
              ))}
            </div>
          ) : null}
          {holdGroups.length ? (
            <Input
              allowClear
              aria-label="Filter holds by sandbox ID"
              placeholder="Filter by sandbox ID"
              value={holdSearch}
              onChange={(event) => setHoldSearch(event.target.value)}
              style={{ width: '100%', maxWidth: 440, marginTop: 8 }}
            />
          ) : null}
          {holdGroups.map((group) => (
            <div key={group.key} data-hold-group={group.key} style={{ marginTop: 12 }}>
              <Space align="center" style={{ marginBottom: 4 }} wrap>
                <Title level={5} style={{ margin: 0 }}>{group.title}</Title>
                <Tag>{group.rows.length}</Tag>
                {uploadAction && group === uploadGroup ? (
                  <Button size="small" danger loading={busy === uploadAction.label} disabled={!!busy} onClick={() => runAction(uploadAction)}>
                    {uploadAction.label}
                  </Button>
                ) : null}
              </Space>
              {group.kinds.map((kind) => (
                <HoldKindRows key={kind.reason} kind={kind} initiallyOpen={group.open} columns={holdColumns(group.key === 'needs_you')}
                  search={holdSearch} truncated={!!holds?.truncated} />
              ))}
            </div>
          ))}
          <details style={{ marginTop: 8 }}>
            <summary>How the gates count sandboxes</summary>
            <Text type="secondary">{gatesHelp}</Text>
          </details>
        </Card>
      ) : null}

      {hasHealth ? (
        <div id="node-audit">
          {eventsError ? (
            <Alert
              type="warning"
              showIcon
              title={`Could not load the audit log: ${eventsError}`}
              description={events ? 'Showing the history as last loaded.' : undefined}
              action={<Button size="small" onClick={() => void loadEvents()}>Retry</Button>}
              style={{ marginBottom: 8 }}
            />
          ) : null}
          <details>
            <summary>Drain history · {events ? history.length ? `${history.length} recent action${history.length === 1 ? '' : 's'}` : 'No actions in recent audit events' : 'Not loaded'}</summary>
            {history.length ? (
              <Table
                size="small"
                rowKey="id"
                dataSource={history}
                pagination={{ pageSize: 10, hideOnSinglePage: true, showSizeChanger: false }}
                columns={[
                  { title: 'When', dataIndex: 'at', width: 200, render: (v: string) => <Tooltip title={v}>{new Date(v).toLocaleString()}</Tooltip> },
                  { title: 'Action', dataIndex: 'action', width: 220, render: (v: string) => <Tag>{v}</Tag> },
                  {
                    title: 'Operator', dataIndex: 'actor',
                    render: (v: string, e) => (e.actorUserId ? <Link href={`/dashboard/users/${e.actorUserId}`}>{v}</Link> : v),
                  },
                  {
                    title: 'Result', dataIndex: 'statusCode', width: 110,
                    render: (v: number, e) => <Tag color={e.success ? 'green' : 'red'}>{v}</Tag>,
                  },
                ]}
              />
            ) : null}
            <Space orientation="vertical" size={0} style={{ marginTop: 8 }}>
              {events && historyMayBeTruncated(events.length, AUDIT_EVENT_MAX_LIMIT) ? (
                <Text type="warning">
                  Only the newest {AUDIT_EVENT_MAX_LIMIT} recorded admin API requests, from every client (the console, the CLI and scripts), were searched; older actions on this node may be missing. The Audit log page reads the same log.
                </Text>
              ) : null}
              <Text type="secondary">
                From the admin audit log, which records admin API writes and their HTTP result, but not their body (a gentle and a forced drain look the same), and keeps them for a limited time. Phase changes the drain reconciler and the drained-node terminator make on their own are not recorded there.
              </Text>
            </Space>
          </details>
        </div>
      ) : null}

      <details open={!hasHealth}>
        <summary>Node details, occupancy and runtimes</summary>
        <Card size="small" title="Node">
          <Descriptions size="small" column={3}>
            <Descriptions.Item label="ID"><Text code copyable>{node.id}</Text></Descriptions.Item>
            <Descriptions.Item label="Address">{node.address || '—'}</Descriptions.Item>
            <Descriptions.Item label="Kubernetes node">{node.k8s_node_name || '—'}</Descriptions.Item>
            <Descriptions.Item label="Instance">
              {/* An API that predates the field sends none. */}
              {node.instance_id ? <Text code copyable>{node.instance_id}</Text> : '—'}
            </Descriptions.Item>
            <Descriptions.Item label="Managed by">{node.managed_by}</Descriptions.Item>
            <Descriptions.Item label="State">{node.state || 'registered'}</Descriptions.Item>
            <Descriptions.Item label="Scheduling">{node.scheduling_reason || node.scheduling_status || '—'}</Descriptions.Item>
            <Descriptions.Item label="Last heartbeat">{node.last_heartbeat ? new Date(node.last_heartbeat).toLocaleString() : '—'}</Descriptions.Item>
            <Descriptions.Item label="Status observed">
              {status ? `${new Date(status.observed_at).toLocaleString()}${status.stale ? ' (stale)' : ''}` : '—'}
            </Descriptions.Item>
            {cordoned !== null ? <Descriptions.Item label="Cordoned">{cordoned}</Descriptions.Item> : null}
            {node.node_group_id ? (
              <Descriptions.Item label="Node group"><Text code copyable>{node.node_group_id}</Text></Descriptions.Item>
            ) : null}
            {runtimeLines !== null ? (
              <Descriptions.Item label="Runtime installations" span="filled">
                {runtimeLines.length ? (
                  <Space orientation="vertical" size={0}>
                    {runtimeLines.map((line) => <Text key={line}>{line}</Text>)}
                  </Space>
                ) : <Text type="secondary">none reported</Text>}
              </Descriptions.Item>
            ) : null}
          </Descriptions>
        </Card>
        <Card size="small" title="Occupancy">
          <Descriptions size="small" column={3}>
            <Descriptions.Item label="Active sandboxes">{countLabel(counts?.sandboxes_active, countsFailed)}</Descriptions.Item>
            <Descriptions.Item label="Node-local snapshots">{countLabel(counts?.sandboxes_local_snapshots, countsFailed)}</Descriptions.Item>
            <Descriptions.Item label="Network slots leased">
              {slots ? `${slots.leased ?? '—'} of ${slots.total ?? '—'} (max ${slots.max_slots ?? '—'})` : '—'}
            </Descriptions.Item>
            <Descriptions.Item label="Slots ready / min">{slots ? `${slots.ready ?? '—'} / ${slots.min_ready ?? '—'}` : '—'}</Descriptions.Item>
            <Descriptions.Item label="Slots degraded">{slots?.degraded ?? '—'}</Descriptions.Item>
            <Descriptions.Item label="Slots quarantined">{slots?.quarantined ?? '—'}</Descriptions.Item>
          </Descriptions>
        </Card>
      </details>

      {hasHealth ? (
        <details>
          <summary>Services and reconcilers</summary>
          {!health ? <Text type="secondary">No status snapshot has been received from this node.</Text> : null}
          {health ? (
            <>
              <Space style={{ marginBottom: 8 }} wrap>
                {!health.reachable ? (
                  <Tag color="red">unreachable</Tag>
                ) : (
                  <Tag color={health.healthy ? 'green' : 'red'}>{health.healthy ? 'healthy' : 'unhealthy'}</Tag>
                )}
                {status?.observed_at ? (
                  <Text type="secondary">
                    as of {new Date(status.observed_at).toLocaleString()}{status.stale ? ' (stale)' : ''}
                  </Text>
                ) : null}
                {health.error ? <Text type="danger">{health.error}</Text> : null}
                {health.node_ctl && !health.node_ctl.reachable ? (
                  <Text type="danger">node-ctl unreachable{health.node_ctl.error ? `: ${health.node_ctl.error}` : ''}</Text>
                ) : null}
              </Space>
              {health.services?.length ? (
                <Space wrap style={{ marginBottom: 8 }}>
                  {health.services.map((service) => (
                    <Tooltip key={service.name} title={service.error || 'reachable'}>
                      <Tag color={service.reachable ? 'green' : 'red'}>{service.name}</Tag>
                    </Tooltip>
                  ))}
                </Space>
              ) : null}
              <Table
                size="small"
                rowKey="name"
                pagination={false}
                dataSource={health.node_ctl?.reconciliations ?? []}
                locale={{ emptyText: health.node_ctl ? 'No reconcilers reported' : 'node-ctl not reachable' }}
                columns={[
                  { title: 'Reconciler', dataIndex: 'name' },
                  { title: 'Last success', dataIndex: 'last_success_at_unix_secs', render: formatUnix },
                  { title: 'Next due', dataIndex: 'next_due_at_unix_secs', render: formatUnix },
                  { title: 'Seen (templates / sandboxes)', render: (_, r) => `${r.templates_seen} / ${r.sandboxes_seen}` },
                  { title: 'Last error', dataIndex: 'last_error', render: (v: string) => (v ? <Text type="danger">{v}</Text> : '—') },
                ]}
              />
            </>
          ) : null}
        </details>
      ) : null}

      <div id="node-sandboxes">
        <Collapse
          items={[{
            key: 'history',
            label: 'History: every sandbox that names this node, newest change first',
            children: (
              <>
                <Space wrap style={{ marginBottom: 8, width: '100%', justifyContent: 'space-between' }}>
                  <Space wrap>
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
                      <Space size={4}>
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
                        <Text>Failed during this drain</Text>
                      </Space>
                    </Tooltip>
                  </Space>
                  <Space>
                    <Button size="small" disabled={!cursor} onClick={() => setCursor(undefined)}>First page</Button>
                    <Button size="small" icon={<ReloadOutlined />} onClick={() => void loadSandboxes()}>Reload</Button>
                    <Button size="small" disabled={!page?.next_cursor} onClick={() => page?.next_cursor && setCursor(page.next_cursor)}>Next 100</Button>
                  </Space>
                </Space>
                {historyIgnored ? (
                  <Alert
                    type="warning"
                    showIcon
                    title="This API ignores the History's order, filters and paging: the list shows the node's first 100 sandboxes by id, unfiltered."
                    style={{ marginBottom: 8 }}
                  />
                ) : null}
                {pageError ? (
                  <Alert
                    type="error"
                    showIcon
                    title={`Could not load this node's sandboxes: ${pageError}`}
                    action={<Button size="small" onClick={() => void loadSandboxes()}>Retry</Button>}
                    style={{ marginBottom: 8 }}
                  />
                ) : null}
                <Table
                  size="small"
                  rowKey="id"
                  loading={page === null && !pageError}
                  dataSource={page?.sandboxes ?? []}
                  pagination={false}
                  locale={{ emptyText: pageError ? 'Not loaded' : historyLifecycles.length || failedOnly ? 'No sandboxes match the filter' : 'No sandboxes placed on this node' }}
                  columns={[
                    {
                      title: 'Sandbox', dataIndex: 'id',
                      render: (sid: string) => <Link href={`/dashboard/sandboxes/${publicSandboxIdFromAny(sid)}`}><code>{publicSandboxIdFromAny(sid)}</code></Link>,
                    },
                    { title: 'Lifecycle', dataIndex: 'lifecycle', width: 140, render: (v: string) => <Tag>{v}</Tag> },
                    {
                      title: 'Changed', dataIndex: 'lifecycle_changed_at', width: 160,
                      render: (v: string | undefined) => (v !== undefined && Number.isFinite(Date.parse(v))
                        ? <Tooltip title={new Date(v).toLocaleString()}>{age(v)} ago</Tooltip>
                        : '—'),
                    },
                    {
                      title: 'Placement', width: 160,
                      render: (_, row) => [row.active_node_id === node.id ? 'active' : '', row.target_node_id === node.id ? 'target' : ''].filter(Boolean).join(', '),
                    },
                  ]}
                />
              </>
            ),
          }]}
        />
      </div>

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
    </Space>
  );
}

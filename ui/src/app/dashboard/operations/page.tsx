import { useEffect, useMemo, useRef, useState } from 'react';
import { Link, useLocation, useSearchParams } from 'wouter';
import { Alert, Button, Input, Select, Space, Table, Tooltip, Typography } from 'antd';
import {
  IconActivity,
  IconAlertCircle,
  IconAlertTriangle,
  IconBan,
  IconCircleCheck,
  IconClock,
  IconInfoCircle,
  IconLoader2,
  IconRefresh,
  IconRotate,
  IconSearch,
} from '@tabler/icons-react';
import type { ColumnsType } from 'antd/es/table';

import { MetricCard, PageHeader, StatusPill, type SemanticTone } from '@/components/ui-primitives';
import { useRecordPage } from '@/components/responsive-records';
import { adminApi } from '@/lib/api';
import { actorsToLookUp, mergeNewest, sandboxTargetForms } from '@/lib/operation-list';
import { publicSandboxIdFromAny } from '@/lib/sandbox-id';
import type { Organization, PublicOperationRecord, User } from '@/lib/types';

const { Text } = Typography;

// `GET /admin/api/v1/operations` (newest first, at most 250 rows).
interface AdminOperation extends PublicOperationRecord {
  org_id: string | null;
  actor_user_id: string | null;
  // Absent on releases that do not report it.
  actor_email?: string | null;
  api_product: string | null;
  target_type: string | null;
  target_id: string | null;
  attempts: number;
}

const ACTOR_LOOKUPS = 6;
const PROBE_CAP = 25;
const PROBE_LIMIT = PROBE_CAP + 1; // 26 so >25 renders as "25+"
const API_MAX_LIMIT = 250;

const STATES = ['queued', 'running', 'succeeded', 'failed', 'canceled', 'expired'] as const;

const OPERATION_KINDS = [
  'create_sandbox',
  'fork_sandbox',
  'update_sandbox',
  'delete_sandbox',
  'start_sandbox',
  'stop_sandbox',
  'pause_sandbox',
  'resume_sandbox',
  'suspend_sandbox',
  'restore_sandbox',
  'wake_sandbox',
  'kill_sandbox',
  'checkpoint_sandbox',
  'enable_sandbox_snapshots',
  'disable_sandbox_snapshots',
  'rollback_sandbox',
  'drop_sandbox_memory',
  'delete_template',
  'create_session',
] as const;

const TARGET_TYPES = ['sandbox', 'session', 'template', 'snapshot', 'volume'] as const;

type OperationsTriageTab = 'all' | 'failed' | 'in_flight';

interface QueueDepthProbe {
  failed: number | null;
  running: number | null;
  queued: number | null;
  loading: boolean;
}

function formatBoundedCount(count: number | null): string {
  if (count === null) return '—';
  return count > PROBE_CAP ? `${PROBE_CAP}+` : String(count);
}

function formatInFlightCount(running: number | null, queued: number | null): string {
  if (running === null || queued === null) return '—';
  if (running > PROBE_CAP || queued > PROBE_CAP || running + queued > PROBE_CAP) return `${PROBE_CAP}+`;
  return String(running + queued);
}

function formatWindowSpan(rows: { created_at: string }[]): string | null {
  if (rows.length < 2) return null;
  let minMs = Infinity;
  let maxMs = -Infinity;
  for (const row of rows) {
    const ms = Date.parse(row.created_at);
    if (!Number.isFinite(ms)) continue;
    if (ms < minMs) minMs = ms;
    if (ms > maxMs) maxMs = ms;
  }
  if (!Number.isFinite(minMs) || !Number.isFinite(maxMs) || maxMs <= minMs) return null;
  const totalSecs = Math.max(1, Math.round((maxMs - minMs) / 1000));
  if (totalSecs < 60) return `${totalSecs}s`;
  const mins = Math.floor(totalSecs / 60);
  if (mins < 60) return `${mins}m`;
  const hours = Math.floor(mins / 60);
  const remMins = mins % 60;
  if (hours < 24) return remMins > 0 ? `${hours}h ${remMins}m` : `${hours}h`;
  const days = Math.floor(hours / 24);
  const remHours = hours % 24;
  return remHours > 0 ? `${days}d ${remHours}h` : `${days}d`;
}

function stateTone(state: string): SemanticTone {
  switch (state) {
    case 'succeeded':
      return 'positive';
    case 'failed':
      return 'negative';
    case 'expired':
      return 'warning';
    case 'running':
    case 'queued':
      return 'info';
    default:
      return 'neutral';
  }
}

function stateIcon(state: string) {
  switch (state) {
    case 'succeeded':
      return <IconCircleCheck size={13} stroke={1.75} />;
    case 'failed':
      return <IconAlertCircle size={13} stroke={1.75} />;
    case 'expired':
      return <IconAlertTriangle size={13} stroke={1.75} />;
    case 'running':
      return <IconLoader2 size={13} stroke={1.75} />;
    case 'queued':
      return <IconClock size={13} stroke={1.75} />;
    case 'canceled':
      return <IconBan size={13} stroke={1.75} />;
    default:
      return null;
  }
}

function rowActionStyle(mobile: boolean) {
  const size = mobile ? 'var(--touch-size)' : 24;
  return {
    display: 'inline-flex',
    alignItems: 'center',
    minWidth: size,
    minHeight: size,
    maxWidth: '100%',
    overflowWrap: 'anywhere',
    fontSize: 'var(--type-compact)',
  } as const;
}

function targetLink(op: AdminOperation, mobile = false) {
  if (!op.target_id) return '-';
  if (op.target_type === 'sandbox') {
    const link = (
      <Link style={rowActionStyle(mobile)} href={`/dashboard/sandboxes/${publicSandboxIdFromAny(op.target_id)}`}>
        <code className="space-mono">{op.target_id}</code>
      </Link>
    );
    // A fork records its source sandbox by the bare UUID, not the sbx_ ID;
    // filtering by either form searches both.
    return op.target_id.startsWith('sbx_') ? link : (
      <Tooltip title={`A fork lists its source sandbox by the bare UUID. Filter by ${publicSandboxIdFromAny(op.target_id)} to find the sandbox's operations and its forks.`}>
        {link}
      </Tooltip>
    );
  }
  if (op.target_type === 'template') {
    return (
      <Link style={rowActionStyle(mobile)} href={`/dashboard/templates/${encodeURIComponent(op.target_id)}`}>
        <code className="space-mono">template:{op.target_id}</code>
      </Link>
    );
  }
  return <code className="space-mono">{op.target_type ? `${op.target_type}:` : ''}{op.target_id}</code>;
}

// The terminal error's message for the cell; the full value goes in a tooltip.
function failureSummary(op: AdminOperation): { text: string; full: string } | null {
  const value = op.terminal_error;
  if (value === null || value === undefined) return null;
  if (typeof value === 'string') return { text: value, full: value };
  const message = typeof (value as { message?: unknown }).message === 'string' ? (value as { message: string }).message : null;
  const full = JSON.stringify(value, null, 2);
  return { text: message ?? JSON.stringify(value), full };
}

// Canceled is an outcome someone chose, not a fault.
const FAULT_STATES = new Set(['failed', 'expired']);

function resultCell(op: AdminOperation) {
  const failed = failureSummary(op);
  const text = op.progress_message || failed?.text || '-';
  const fault = FAULT_STATES.has(op.state);
  const body = fault ? (
    <Text style={{ color: 'var(--negative-fg)', overflowWrap: 'anywhere', wordBreak: 'break-word' }}>{text}</Text>
  ) : (
    <span style={{ overflowWrap: 'anywhere', wordBreak: 'break-word' }}>{text}</span>
  );
  return (
    <Space size={6} wrap>
      {op.terminal_error_code ? (
        <StatusPill tone={fault ? 'negative' : 'neutral'}>
          <span className="space-mono">{op.terminal_error_code}</span>
        </StatusPill>
      ) : null}
      {failed ? (
        <Tooltip title={<pre style={{ margin: 0, whiteSpace: 'pre-wrap' }}>{failed.full}</pre>}>{body}</Tooltip>
      ) : body}
    </Space>
  );
}

interface OperationsUrlState {
  state?: string;
  org_id?: string;
  kind?: string;
  target_type?: string;
  target_id?: string;
  op?: string;
}

function readUrlFilters(params: URLSearchParams): OperationsUrlState {
  const rawState = params.get('state')?.trim() || undefined;
  const validState = rawState && (rawState === 'in_flight' || (STATES as readonly string[]).includes(rawState))
    ? rawState
    : undefined;
  const rawKind = params.get('kind')?.trim() || undefined;
  const validKind = rawKind && (OPERATION_KINDS as readonly string[]).includes(rawKind) ? rawKind : undefined;
  const rawTargetType = params.get('target_type')?.trim() || undefined;
  const validTargetType = rawTargetType && (TARGET_TYPES as readonly string[]).includes(rawTargetType)
    ? rawTargetType
    : undefined;
  return {
    state: validState,
    org_id: params.get('org_id')?.trim() || undefined,
    kind: validKind,
    target_type: validTargetType,
    target_id: params.get('target_id')?.trim() || undefined,
    op: params.get('op')?.trim() || undefined,
  };
}

function buildUrlQuery(filters: OperationsUrlState): string {
  const params = new URLSearchParams();
  if (filters.state) params.set('state', filters.state);
  if (filters.org_id) params.set('org_id', filters.org_id);
  if (filters.kind) params.set('kind', filters.kind);
  if (filters.target_type) params.set('target_type', filters.target_type);
  if (filters.target_id) params.set('target_id', filters.target_id);
  if (filters.op) params.set('op', filters.op);
  const encoded = params.toString();
  return encoded ? `?${encoded}` : '';
}

export default function OperationsPage() {
  const [pathname, navigate] = useLocation();
  const [searchParams] = useSearchParams();
  const initial = useMemo(() => readUrlFilters(searchParams), []);

  const [operations, setOperations] = useState<AdminOperation[]>([]);
  const page = useRecordPage(operations, 'operations');
  const [orgs, setOrgs] = useState<Organization[]>([]);
  const [orgsError, setOrgsError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const [state, setState] = useState<string | undefined>(initial.state);
  const [orgId, setOrgId] = useState<string | undefined>(initial.org_id);
  const [kind, setKind] = useState<string | undefined>(initial.kind);
  const [targetType, setTargetType] = useState<string | undefined>(initial.target_type);
  const [targetInput, setTargetInput] = useState(initial.target_id ?? '');
  const [targetId, setTargetId] = useState(initial.target_id ?? '');
  const [opInput, setOpInput] = useState(initial.op ?? '');
  const [opId, setOpId] = useState(initial.op ?? '');
  const [limit, setLimit] = useState(100);

  const [queueDepth, setQueueDepth] = useState<QueueDepthProbe>({
    failed: null,
    running: null,
    queued: null,
    loading: true,
  });

  // Only the newest request may write its answer.
  const request = useRef(0);
  const probeRequest = useRef(0);

  // Sync URL when filter state changes.
  useEffect(() => {
    const nextSearch = buildUrlQuery({
      state,
      org_id: orgId,
      kind,
      target_type: targetType,
      target_id: targetId.trim() || undefined,
      op: opId.trim() || undefined,
    });
    const currentSearch = window.location.search;
    if (nextSearch !== currentSearch) {
      navigate(`${pathname}${nextSearch}`, { replace: true });
    }
  }, [state, orgId, kind, targetType, targetId, opId, pathname]);

  // React to external URL navigation (e.g., clicking a deep link or Back button).
  const searchKey = searchParams.toString();
  useEffect(() => {
    const parsed = readUrlFilters(searchParams);
    setState((prev) => (prev === parsed.state ? prev : parsed.state));
    setOrgId((prev) => (prev === parsed.org_id ? prev : parsed.org_id));
    setKind((prev) => (prev === parsed.kind ? prev : parsed.kind));
    setTargetType((prev) => (prev === parsed.target_type ? prev : parsed.target_type));
    setTargetId((prev) => (prev === (parsed.target_id ?? '') ? prev : (parsed.target_id ?? '')));
    setTargetInput((prev) => (prev === (parsed.target_id ?? '') ? prev : (parsed.target_id ?? '')));
    setOpId((prev) => (prev === (parsed.op ?? '') ? prev : (parsed.op ?? '')));
    setOpInput((prev) => (prev === (parsed.op ?? '') ? prev : (parsed.op ?? '')));
  }, [searchKey]);

  const applyTyped = (typed: { target?: string; op?: string } = {}) => {
    const nextTarget = (typed.target ?? targetInput).trim();
    const nextOp = (typed.op ?? opInput).trim();
    setTargetId(nextTarget);
    setOpId(nextOp);
    return nextTarget !== targetId || nextOp !== opId;
  };

  const withTypedFilters = <V,>(set: (value: V) => void) => (value: V) => {
    applyTyped();
    set(value);
  };

  const withListFilter = <V,>(set: (value: V) => void) => (value: V) => {
    setOpInput('');
    applyTyped({ op: '' });
    set(value);
  };

  const resetFilters = () => {
    setState(undefined);
    setOrgId(undefined);
    setKind(undefined);
    setTargetType(undefined);
    setTargetInput('');
    setTargetId('');
    setOpInput('');
    setOpId('');
    setLimit(100);
  };

  const hasFilters = Boolean(
    state || orgId || kind || targetType || targetInput.trim() || targetId || opInput.trim() || opId || limit !== 100,
  );

  const loadQueueDepth = () => {
    const current = ++probeRequest.current;
    setQueueDepth((prev) => ({ ...prev, loading: true }));
    Promise.allSettled([
      adminApi.get<AdminOperation[]>(`/v1/operations?state=failed&limit=${PROBE_LIMIT}`),
      adminApi.get<AdminOperation[]>(`/v1/operations?state=running&limit=${PROBE_LIMIT}`),
      adminApi.get<AdminOperation[]>(`/v1/operations?state=queued&limit=${PROBE_LIMIT}`),
    ]).then(([failedRes, runningRes, queuedRes]) => {
      if (current !== probeRequest.current) return;
      setQueueDepth({
        failed: failedRes.status === 'fulfilled' ? failedRes.value.length : null,
        running: runningRes.status === 'fulfilled' ? runningRes.value.length : null,
        queued: queuedRes.status === 'fulfilled' ? queuedRes.value.length : null,
        loading: false,
      });
    });
  };

  const load = () => {
    const current = ++request.current;
    const directOp = opId.trim();
    setLoading(true);

    if (directOp) {
      adminApi
        .get<AdminOperation>(`/v1/operations/${encodeURIComponent(directOp)}`)
        .then((row) => {
          if (current !== request.current) return;
          setOperations(row ? [row] : []);
          setError(null);
        })
        .catch((err: unknown) => {
          if (current !== request.current) return;
          setOperations([]);
          setError(err instanceof Error ? err.message : `Operation ${directOp} not found`);
        })
        .finally(() => {
          if (current === request.current) setLoading(false);
        });
      return;
    }

    const queryState = (effectiveState: string | undefined, target: string | null) => {
      const params = new URLSearchParams({ limit: String(limit) });
      if (effectiveState) params.set('state', effectiveState);
      if (orgId) params.set('org_id', orgId);
      if (kind) params.set('kind', kind);
      if (targetType) params.set('target_type', targetType);
      if (target) params.set('target_id', target);
      return adminApi.get<AdminOperation[]>(`/v1/operations?${params}`);
    };

    const typed = targetId.trim() || null;
    const targetForms = typed && (!targetType || targetType === 'sandbox') ? sandboxTargetForms(typed) : null;
    const statesToQuery: (string | undefined)[] = state === 'in_flight' ? ['running', 'queued'] : [state];

    const calls: Promise<AdminOperation[]>[] = [];
    for (const s of statesToQuery) {
      if (targetForms) {
        for (const form of targetForms) calls.push(queryState(s, form));
      } else {
        calls.push(queryState(s, typed));
      }
    }

    const promise = calls.length === 1
      ? calls[0]
      : Promise.all(calls).then((pages) => mergeNewest(pages, limit));

    promise
      .then((rows) => {
        if (current !== request.current) return;
        setOperations(rows);
        setError(null);
      })
      .catch((err: unknown) => {
        if (current !== request.current) return;
        setError(err instanceof Error ? err.message : 'Failed to load operations');
      })
      .finally(() => {
        if (current === request.current) setLoading(false);
      });
  };

  // A manual refresh can retain matching rows, but a different query cannot.
  useEffect(() => {
    setOperations([]);
    setError(null);
    load();
  }, [state, orgId, kind, targetType, targetId, opId, limit]);

  const loadOrgs = () => {
    adminApi
      .get<Organization[]>('/v1/orgs')
      .then(rows => {
        setOrgs(rows);
        setOrgsError(null);
      })
      .catch((err: unknown) => setOrgsError(err instanceof Error ? err.message : 'Failed to load organizations'));
  };

  useEffect(() => {
    loadQueueDepth();
    loadOrgs();
  }, []);

  const orgNames = useMemo(() => new Map(orgs.map((org) => [org.id, org.name])), [orgs]);

  // Resolve each distinct actor to an email. One queue per page keeps at
  // most ACTOR_LOOKUPS lookups in flight across loads; leaving the page
  // cancels them.
  const [actorEmails, setActorEmails] = useState<Record<string, string>>({});
  const actorQueue = useRef<string[]>([]);
  const actorPending = useRef(new Set<string>());
  const actorInFlight = useRef(0);
  const actorAbort = useRef<AbortController | null>(null);
  useEffect(() => {
    actorAbort.current = new AbortController();
    return () => actorAbort.current?.abort();
  }, []);
  const pumpActors = () => {
    const signal = actorAbort.current?.signal;
    while (signal && !signal.aborted && actorInFlight.current < ACTOR_LOOKUPS && actorQueue.current.length) {
      const userId = actorQueue.current.shift()!;
      actorInFlight.current += 1;
      adminApi
        .get<User>(`/v1/users/${userId}`, { signal })
        .then((u) => {
          if (!signal.aborted) setActorEmails((current) => ({ ...current, [userId]: u.email }));
        })
        .catch(() => {})
        .finally(() => {
          actorInFlight.current -= 1;
          actorPending.current.delete(userId);
          pumpActors();
        });
    }
  };
  useEffect(() => {
    const missing = actorsToLookUp(operations).filter(
      (userId) => !(userId in actorEmails) && !actorPending.current.has(userId),
    );
    for (const userId of missing) {
      actorPending.current.add(userId);
      actorQueue.current.push(userId);
    }
    pumpActors();
  }, [operations]);

  const viewSummary = useMemo(() => {
    let succeeded = 0;
    for (const op of operations) {
      if (op.state === 'succeeded') succeeded += 1;
    }
    const span = formatWindowSpan(operations);
    return { total: operations.length, succeeded, span };
  }, [operations]);

  const activeTriageTab: OperationsTriageTab | null = opId.trim()
    ? null
    : !state ? 'all' : state === 'failed' ? 'failed' : state === 'in_flight' ? 'in_flight' : null;

  const noSnapshot = !operations.length && (loading || error !== null);
  const summaryStatus = loading ? 'Loading operations…' : 'Operations unavailable';
  const failedDisplay = formatBoundedCount(queueDepth.failed);
  const inFlightDisplay = formatInFlightCount(queueDepth.running, queueDepth.queued);
  const inFlightNumeric = (queueDepth.running ?? 0) + (queueDepth.queued ?? 0);
  const isTruncated = !opId.trim() && operations.length === limit;

  const selectTriageTab = (tab: OperationsTriageTab) => {
    setOpInput('');
    setOpId('');
    if (tab === 'all') setState(undefined);
    else if (tab === 'failed') setState('failed');
    else setState('in_flight');
  };

  const handleRefresh = () => {
    loadQueueDepth();
    if (orgsError) loadOrgs();
    if (!applyTyped()) load();
  };

  const operationLookup = (id: string, mobile = false) => (
    <button
      type="button"
      aria-label={`Filter by operation ${id}`}
      onClick={() => {
        setOpInput(id);
        setOpId(id);
      }}
      className="space-mono space-inline-link"
      style={{ ...rowActionStyle(mobile), background: 'none', border: 0, padding: 0, textAlign: 'left', cursor: 'pointer' }}
    >
      {id}
    </button>
  );

  const columns: ColumnsType<AdminOperation> = [
    {
      title: 'Requested',
      dataIndex: 'created_at',
      width: 126,
      render: (v: string) => (
        <Tooltip title={v}>
          <span className="space-tabular" style={{ whiteSpace: 'nowrap', fontSize: 'var(--type-compact)' }}>
            {new Date(v).toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' })}
          </span>
        </Tooltip>
      ),
    },
    {
      title: 'Operation & target',
      dataIndex: 'kind',
      width: 310,
      render: (v: string, op) => (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 4 }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 6, flexWrap: 'wrap' }}>
            <code className="space-mono" style={{ fontSize: 'var(--type-compact)', color: 'var(--fg-primary)', overflowWrap: 'anywhere' }}>
              {v}
            </code>
            {operationLookup(op.id)}
          </div>
          <div style={{ fontSize: 'var(--type-compact)', overflowWrap: 'anywhere' }}>{targetLink(op)}</div>
        </div>
      ),
    },
    {
      title: 'State',
      dataIndex: 'state',
      width: 136,
      render: (v: string) => (
        <StatusPill tone={stateTone(v)} icon={stateIcon(v)}>
          {v}
        </StatusPill>
      ),
    },
    {
      title: 'Organization & actor',
      dataIndex: 'org_id',
      width: 230,
      render: (v: string | null, op) => {
        const actor = op.actor_user_id ? (op.actor_email ?? actorEmails[op.actor_user_id] ?? op.actor_user_id) : null;
        return (
          <div style={{ display: 'flex', flexDirection: 'column', gap: 4 }}>
            {v ? (
              <Link href={`/dashboard/orgs/${v}`} style={rowActionStyle(false)}>
                {orgNames.get(v) ?? v}
              </Link>
            ) : (
              <span style={{ color: 'var(--fg-tertiary)' }}>-</span>
            )}
            {op.actor_user_id && actor ? (
              <Link
                href={`/dashboard/users/${op.actor_user_id}`}
                style={{ ...rowActionStyle(false), color: 'var(--fg-secondary)' }}
              >
                {actor}
              </Link>
            ) : null}
          </div>
        );
      },
    },
    {
      title: 'Result',
      render: (_, op) => (
        <div style={{ overflowWrap: 'anywhere', wordBreak: 'break-word', lineHeight: 1.4 }}>
          {resultCell(op)}
        </div>
      ),
    },
  ];

  const triageTabs: { key: OperationsTriageTab; label: string; badge?: string }[] = [
    { key: 'all', label: 'All recent' },
    { key: 'failed', label: 'Failed', badge: queueDepth.failed !== null ? failedDisplay : undefined },
    { key: 'in_flight', label: 'In flight', badge: queueDepth.running !== null && queueDepth.queued !== null ? inFlightDisplay : undefined },
  ];

  return (
    <div>
      <PageHeader
        title="Operations"
        subtitle="Track asynchronous lifecycle mutations, template builds, and node drain jobs"
        actions={
          <Tooltip title="Refresh operations and queue probes">
            <Button
              shape="circle"
              icon={<IconRefresh size={16} stroke={1.75} />}
              onClick={handleRefresh}
              loading={loading || queueDepth.loading}
              aria-label="Refresh operations"
            />
          </Tooltip>
        }
      />

      <div className="space-metric-strip">
        <MetricCard
          label="Failed (fleet)"
          value={failedDisplay}
          tone={(queueDepth.failed ?? 0) > 0 ? 'negative' : 'neutral'}
          meta={state === 'failed' ? 'Filtered to failed (click to show all)' : 'Independent probe (capped at 25+)'}
          icon={<IconAlertCircle size={15} stroke={1.75} />}
          onClick={() => selectTriageTab(state === 'failed' ? 'all' : 'failed')}
        />
        <MetricCard
          label="In flight (fleet)"
          value={inFlightDisplay}
          tone={inFlightNumeric > 0 ? 'warning' : 'neutral'}
          meta={`${formatBoundedCount(queueDepth.running)} running · ${formatBoundedCount(queueDepth.queued)} queued`}
          icon={<IconClock size={15} stroke={1.75} />}
          onClick={() => selectTriageTab(state === 'in_flight' ? 'all' : 'in_flight')}
        />
        <MetricCard
          label="Loaded rows"
          value={noSnapshot ? '—' : viewSummary.total}
          meta={
            noSnapshot ? summaryStatus : opId.trim()
              ? `Direct lookup: ${opId.trim()}`
              : viewSummary.span
                ? `Newest ${limit} · spans ${viewSummary.span}`
                : `Newest ${limit} requested`
          }
          icon={<IconActivity size={15} stroke={1.75} />}
          onClick={state ? () => selectTriageTab('all') : undefined}
        />
        <MetricCard
          label="Succeeded in view"
          value={noSnapshot ? '—' : viewSummary.succeeded}
          tone={noSnapshot ? 'neutral' : 'positive'}
          meta={noSnapshot ? summaryStatus : state === 'succeeded' ? 'Filtered to succeeded' : `In current ${viewSummary.total}-row window`}
          icon={<IconCircleCheck size={15} stroke={1.75} />}
          onClick={() => withListFilter(setState)(state === 'succeeded' ? undefined : 'succeeded')}
        />
      </div>

      <div className="space-triage-tabs" role="group" aria-label="Operation triage">
        {triageTabs.map((item) => (
          <button
            key={item.key}
            type="button"
            aria-pressed={activeTriageTab === item.key}
            className="space-triage-pill"
            data-active={activeTriageTab === item.key ? 'true' : 'false'}
            onClick={() => selectTriageTab(item.key)}
          >
            <span>{item.label}</span>
            {item.badge !== undefined ? <span className="space-triage-count">{item.badge}</span> : null}
          </button>
        ))}
      </div>

      {orgsError && (
        <Alert
          type="warning" showIcon style={{ marginBottom: 12 }}
          title={`Organization choices unavailable: ${orgsError}`}
          action={<Button size="small" onClick={loadOrgs}>Retry</Button>}
        />
      )}
      <div className="space-filter-bar space-operation-filters">
        <Input
          allowClear
          placeholder="Operation ID"
          prefix={<IconSearch size={14} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} />}
          value={opInput}
          onChange={(e) => {
            setOpInput(e.target.value);
            if (!e.target.value) applyTyped({ op: '' });
          }}
          onPressEnter={() => applyTyped()}
          style={{ flex: '1 1 170px', minWidth: 0, maxWidth: '100%' }}
          aria-label="Operation ID"
        />
        <Select
          allowClear
          placeholder="State"
          value={state === 'in_flight' ? undefined : state}
          onChange={withListFilter(setState)}
          style={{ flex: '1 1 130px', minWidth: 0, maxWidth: '100%' }}
          options={STATES.map((s) => ({ value: s, label: s }))}
          aria-label="State"
        />
        <Select
          allowClear
          showSearch
          placeholder="Kind"
          value={kind}
          onChange={withListFilter(setKind)}
          style={{ flex: '1 1 175px', minWidth: 0, maxWidth: '100%' }}
          options={OPERATION_KINDS.map((k) => ({ value: k, label: k }))}
          aria-label="Kind"
        />
        <Select
          allowClear
          placeholder="Target type"
          value={targetType}
          onChange={withListFilter(setTargetType)}
          style={{ flex: '1 1 130px', minWidth: 0, maxWidth: '100%' }}
          options={TARGET_TYPES.map((t) => ({ value: t, label: t }))}
          aria-label="Target type"
        />
        <Input
          allowClear
          placeholder="Target ID"
          title="Forks are listed under their source sandbox's bare UUID; an sbx_ ID or a UUID finds both."
          suffix={
            <Tooltip trigger={['hover', 'focus', 'click']} title="Forks are listed under their source sandbox's bare UUID. An sbx_ ID or a bare UUID, dashed or not, searches both forms so the sandbox's own operations and its forks are included.">
              <button type="button" aria-label="Target ID search help" style={{ display: 'inline-flex', color: 'var(--fg-secondary)', border: 0, background: 'none', padding: 4, cursor: 'help' }}>
                <IconInfoCircle size={15} stroke={1.75} />
              </button>
            </Tooltip>
          }
          value={targetInput}
          onChange={(e) => {
            setTargetInput(e.target.value);
            if (!e.target.value) applyTyped({ target: '' });
          }}
          onPressEnter={() => applyTyped()}
          style={{ flex: '1 1 155px', minWidth: 0, maxWidth: '100%' }}
          aria-label="Target ID"
        />
        <Select
          allowClear
          showSearch
          optionFilterProp="label"
          placeholder="Organization"
          value={orgId}
          onChange={withListFilter(setOrgId)}
          style={{ flex: '1 1 150px', minWidth: 0, maxWidth: '100%' }}
          options={orgs.map((org) => ({ value: org.id, label: org.name }))}
          aria-label="Organization"
        />
        <Select
          value={limit}
          onChange={withTypedFilters(setLimit)}
          style={{ width: 144, flexShrink: 0 }}
          options={[50, 100, API_MAX_LIMIT].map((n) => ({ value: n, label: `Newest ${n}` }))}
          aria-label="Row limit"
        />
        <Button
          onClick={() => {
            if (!applyTyped()) load();
          }}
        >
          Apply
        </Button>
        <Button
          type="text"
          icon={<IconRotate size={15} stroke={1.75} />}
          onClick={resetFilters}
          disabled={!hasFilters}
        >
          Reset
        </Button>
      </div>

      {isTruncated ? (
        <div
          style={{
            display: 'flex',
            alignItems: 'center',
            gap: 6,
            marginBottom: 10,
            fontSize: 'var(--type-compact)',
            color: 'var(--fg-secondary)',
          }}
        >
          <IconInfoCircle size={14} stroke={1.75} style={{ flexShrink: 0 }} />
          <span className="space-tabular">
            Showing newest {limit} matching{viewSummary.span ? ` (spans ${viewSummary.span}; API cap ${API_MAX_LIMIT})` : ` (API cap ${API_MAX_LIMIT})`}. Narrow by state, kind, org, target, or operation ID to look further back.
          </span>
        </div>
      ) : null}

      {error ? (
        <Alert
          type="error"
          showIcon
          title={operations.length ? `${error}. Showing previously loaded operations.` : error}
          action={<Button size="small" loading={loading} onClick={load}>Retry</Button>}
          style={{ marginBottom: 14 }}
        />
      ) : null}

      <section
        ref={page.results}
        tabIndex={-1}
        className="space-panel space-admin-collection"
        data-compact-at="activity"
        aria-label="Operations results"
      >
        <div className="space-desktop-only">
          <Table
            className="compact-table"
            columns={columns}
            dataSource={page.rows}
            rowKey="id"
            size="small"
            loading={loading}
            scroll={{ x: 960 }}
            pagination={false}
            locale={{ emptyText: loading ? null : error ? 'Not loaded' : 'No operations match these filters' }}
          />
        </div>

        <div className="space-mobile-only">
          {operations.length === 0 ? (
            <div style={{ padding: 18, fontSize: 'var(--type-compact)', color: 'var(--fg-secondary)' }}>
              {loading ? 'Loading operations...' : error ? 'Not loaded' : 'No operations match these filters'}
            </div>
          ) : (
            <div className="space-mobile-list">
              {page.rows.map((op) => {
                const actor = op.actor_user_id
                  ? (op.actor_email ?? actorEmails[op.actor_user_id] ?? op.actor_user_id)
                  : null;
                return (
                  <div key={op.id} className="space-mobile-row">
                    <div className="space-mobile-row-head">
                      <code
                        className="space-mono"
                        style={{
                          fontSize: 'var(--type-compact)',
                          fontWeight: 500,
                          color: 'var(--fg-primary)',
                          overflowWrap: 'anywhere',
                          minWidth: 0,
                        }}
                      >
                        {op.kind}
                      </code>
                      <span style={{ flexShrink: 0 }}>
                        <StatusPill tone={stateTone(op.state)} icon={stateIcon(op.state)}>
                          {op.state}
                        </StatusPill>
                      </span>
                    </div>

                    {operationLookup(op.id, true)}
                    <div
                      className="space-mono"
                      style={{
                        fontSize: 'var(--type-compact)',
                        overflowWrap: 'anywhere',
                      }}
                    >
                      {targetLink(op, true)}
                    </div>

                    <div className="space-mobile-row-meta" style={{ justifyContent: 'space-between' }}>
                      <div style={{ display: 'inline-flex', alignItems: 'center', flexWrap: 'wrap', gap: '4px 10px', minWidth: 0 }}>
                        {op.org_id ? (
                          <Link
                            href={`/dashboard/orgs/${op.org_id}`}
                            className="space-inline-link"
                            style={rowActionStyle(true)}
                          >
                            {orgNames.get(op.org_id) ?? op.org_id}
                          </Link>
                        ) : (
                          <span style={{ color: 'var(--fg-tertiary)' }}>-</span>
                        )}
                        {op.actor_user_id && actor ? (
                          <Link
                            href={`/dashboard/users/${op.actor_user_id}`}
                            style={{
                              ...rowActionStyle(true),
                              color: 'var(--fg-secondary)',
                              textDecoration: 'none',
                            }}
                          >
                            {actor}
                          </Link>
                        ) : null}
                      </div>
                      <Tooltip title={op.created_at}>
                        <span
                          className="space-tabular"
                          style={{
                            whiteSpace: 'nowrap',
                            marginLeft: 'auto',
                            color: 'var(--fg-tertiary)',
                          }}
                        >
                          {new Date(op.created_at).toLocaleString([], {
                            month: 'short',
                            day: 'numeric',
                            hour: '2-digit',
                            minute: '2-digit',
                          })}
                        </span>
                      </Tooltip>
                    </div>

                    <div
                      style={{
                        fontSize: 'var(--type-compact)',
                        overflowWrap: 'anywhere',
                        wordBreak: 'break-word',
                        lineHeight: 1.4,
                        minWidth: 0,
                      }}
                    >
                      {resultCell(op)}
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </div>
        {page.pager}
      </section>
    </div>
  );
}

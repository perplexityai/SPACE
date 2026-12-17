// Panels built from the admin debug route and the operations log: where the
// sandbox runs and ran, what happened to it, and what it was given.

import { useEffect, useMemo, useRef, useState } from 'react';
import { Link } from 'wouter';
import { Alert, Descriptions, Space, Table, Tooltip, Typography } from 'antd';
import {
  IconAlertTriangle,
  IconCpu,
  IconDatabase,
  IconHistory,
  IconServer,
} from '@tabler/icons-react';
import type { ColumnsType } from 'antd/es/table';

import { adminApi } from '@/lib/api';
import type { AdminOperationRecord } from '@/lib/public-api';
import {
  envNames,
  formatAge,
  formatBytes,
  formatMetadataValue,
  quarantineStatus,
  sectionData,
  sectionError,
  sortedTimeline,
  summarizeTimelineDetail,
  type DebugPod,
  type DebugSection,
  type DebugPort,
  type DebugQuarantineEvent,
  type DebugTimelineEvent,
  type SandboxDebug,
} from '@/lib/sandbox-debug';
import { tablePagination } from '@/lib/table-pagination';
import { actorsToLookUp } from '@/lib/operation-list';
import type { AdminUser, Organization } from '@/lib/types';
import { SectionPanel, StatusPill, type SemanticTone } from '@/components/ui-primitives';

const { Text } = Typography;

function When({ value, nowMs }: { value: string | null | undefined; nowMs: number }) {
  if (!value) return <Text type="secondary">-</Text>;
  return (
    <Tooltip title={new Date(value).toLocaleString()}>
      <span className="space-tabular">{formatAge(value, nowMs)} ago</span>
    </Tooltip>
  );
}

function SectionError({ error, what }: { error: string | null; what?: string }) {
  return error ? (
    <Alert
      type="warning"
      showIcon
      title={`Could not load${what ? ` ${what}` : ''}: ${error}`}
      style={{ marginBottom: 12 }}
    />
  ) : null;
}

// The debug read as the cards see it. `error` is set when the whole request
// failed; a single failed section carries its own error. Neither may render
// as empty data ("none", "No pods recorded").
export interface DebugView {
  debug: SandboxDebug | null;
  error: string | null;
  // The inventory generation the read that produced this view started in
  // (`observePeriodic`), or null before the first.
  generation: number | null;
}

function sectionState(view: DebugView, section: DebugSection<unknown> | undefined) {
  const error = view.error ?? (view.debug ? sectionError(section) : null);
  return { error, pending: !view.debug && !view.error };
}

const unknown = <Text type="secondary">-</Text>;

export function OrgLink({ orgId }: { orgId: string | null }) {
  const [org, setOrg] = useState<Organization | null>(null);
  useEffect(() => {
    setOrg(null);
    if (!orgId) return;
    adminApi.get<Organization>(`/v1/orgs/${orgId}`).then(setOrg).catch(() => setOrg(null));
  }, [orgId]);
  if (!orgId) return <Text type="secondary">-</Text>;
  return (
    <Link href={`/dashboard/orgs/${orgId}`}>
      {org ? org.name : <code className="space-mono">{orgId}</code>}
    </Link>
  );
}

function UserAnchor({ userId, email }: { userId: string | null; email: string | null | undefined }) {
  if (!userId) return <Text type="secondary">-</Text>;
  return (
    <Link href={`/dashboard/users/${userId}`}>
      {email ? email : <code className="space-mono">{userId}</code>}
    </Link>
  );
}

export function UserLink({ userId }: { userId: string | null }) {
  const [user, setUser] = useState<AdminUser | null>(null);
  useEffect(() => {
    setUser(null);
    if (!userId) return;
    adminApi.get<AdminUser>(`/v1/users/${userId}`).then(setUser).catch(() => setUser(null));
  }, [userId]);
  return <UserAnchor userId={userId} email={user?.email} />;
}

// Emails of the given users, each looked up once while the caller is
// mounted. A failed lookup is tried again when the set of users changes.
function useUserEmails(userIds: string[]): Map<string, string> {
  const [emails, setEmails] = useState<Map<string, string>>(() => new Map());
  const requested = useRef(new Set<string>());
  useEffect(() => {
    for (const userId of userIds) {
      if (requested.current.has(userId)) continue;
      requested.current.add(userId);
      adminApi.get<AdminUser>(`/v1/users/${userId}`)
        .then((user) => setEmails((known) => new Map(known).set(userId, user.email)))
        .catch(() => { requested.current.delete(userId); });
    }
  }, [userIds.join(',')]);
  return emails;
}

function nodeRoleTone(role: string | null | undefined): SemanticTone {
  switch (role) {
    case 'worker': return 'info';
    case 'builder': return 'positive';
    case 'cluster': return 'warning';
    default: return 'neutral';
  }
}

function nodeLabel(name: string | null, address: string | null, role: string | null) {
  if (!name && !address) return <Text type="secondary">none</Text>;
  return (
    <Space size={6} wrap>
      <span style={{ overflowWrap: 'anywhere' }}>{name || address}</span>
      {role ? <StatusPill tone={nodeRoleTone(role)}>{role}</StatusPill> : null}
      {name && address ? <Text type="secondary" className="space-mono" style={{ fontSize: 12, whiteSpace: 'nowrap' }}>{address}</Text> : null}
    </Space>
  );
}

export function PlacementCard({ view, nowMs }: { view: DebugView; nowMs: number }) {
  const { debug } = view;
  const placement = sectionData(debug?.placement);
  const pods = sectionData(debug?.pods) ?? [];
  const placementState = sectionState(view, debug?.placement);
  const podsState = sectionState(view, debug?.pods);
  const node = (name: string | null | undefined, address: string | null | undefined, role: string | null | undefined) =>
    placement ? nodeLabel(name ?? null, address ?? null, role ?? null) : unknown;
  const podColumns: ColumnsType<DebugPod> = [
    {
      title: 'Pod',
      dataIndex: 'pod_name',
      render: (name: string, pod) => (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 3, minWidth: 0 }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 6, flexWrap: 'wrap', minWidth: 0 }}>
            <Tooltip title={name}>
              <Text code copyable={{ text: name }} className="space-mono" style={{ fontSize: 11.5, overflowWrap: 'anywhere' }}>
                {name.length > 34 ? `${name.slice(0, 18)}…${name.slice(-10)}` : name}
              </Text>
            </Tooltip>
            {pod.active ? <StatusPill tone="positive">active</StatusPill> : null}
          </div>
          <Text type="secondary" style={{ fontSize: 11.5 }}>
            {pod.pod_namespace} · gen {pod.generation}
          </Text>
        </div>
      ),
    },
    {
      title: 'Node',
      dataIndex: 'k8s_node_name',
      render: (v: string | null, pod) => (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 2, minWidth: 0 }}>
          <span style={{ fontSize: 12.5, overflowWrap: 'anywhere' }}>{v || '-'}</span>
          {pod.pod_ip ? <span className="space-mono" style={{ fontSize: 11.5, color: 'var(--fg-tertiary)' }}>{pod.pod_ip}</span> : null}
        </div>
      ),
    },
    {
      title: 'State',
      dataIndex: 'state',
      width: 96,
      render: (v: string) => <StatusPill tone={v === 'running' ? 'positive' : 'neutral'}>{v}</StatusPill>,
    },
  ];
  return (
    <SectionPanel
      title={(
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
          <IconServer size={16} stroke={1.75} style={{ color: 'var(--fg-secondary)' }} />
          <span>Placement and pods</span>
        </span>
      )}
    >
      <SectionError what="placement" error={placementState.error} />
      {podsState.error !== placementState.error ? <SectionError what="pods" error={podsState.error} /> : null}
      <Descriptions size="small" column={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }} style={{ marginBottom: 12 }}>
        <Descriptions.Item label="Placement">{placement?.state ?? '-'}</Descriptions.Item>
        <Descriptions.Item label="Changed">
          <When value={placement?.changed_at} nowMs={nowMs} />
        </Descriptions.Item>
        <Descriptions.Item label="Active node" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>
          {node(placement?.active_k8s_node_name, placement?.active_node_address, placement?.active_node_role)}
        </Descriptions.Item>
        <Descriptions.Item label="Target node" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>
          {node(placement?.target_k8s_node_name, placement?.target_node_address, placement?.target_node_role)}
        </Descriptions.Item>
      </Descriptions>
      <Table
        columns={podColumns}
        dataSource={pods}
        rowKey="id"
        size="small"
        className="compact-table"
        pagination={false}
        scroll={pods.length > 0 ? { x: 420 } : undefined}
        loading={podsState.pending}
        locale={{ emptyText: podsState.error ? 'Could not load pods' : 'No pods recorded' }}
      />
    </SectionPanel>
  );
}

export function ResourcesCard({ view, nowMs }: { view: DebugView; nowMs: number }) {
  const { debug } = view;
  const resources = sectionData(debug?.resources);
  const ports = sectionData(debug?.ports) ?? [];
  const resourcesState = sectionState(view, debug?.resources);
  const portsState = sectionState(view, debug?.ports);
  const observed = resources?.observed ?? null;
  // "template default" and "none" are answers only when the section loaded.
  const shape = (value: number | null | undefined, unit: string) =>
    !resources
      ? unknown
      : value === null || value === undefined
        ? <Text type="secondary">template default</Text>
        : <span className="space-tabular">{`${value}${unit}`}</span>;
  // Only variable names: values can hold credentials.
  const envKeys = envNames(resources?.env);
  const metadata = Object.entries(resources?.metadata ?? {});
  const portColumns: ColumnsType<DebugPort> = [
    { title: 'Port', dataIndex: 'guest_port', width: 64, render: (v: number) => <span className="space-mono space-tabular">{v}</span> },
    { title: 'Protocol', dataIndex: 'protocol', width: 78 },
    { title: 'Visibility', dataIndex: 'visibility', width: 82 },
    {
      title: 'State',
      render: (_, port) => `${port.desired_state} / ${port.apply_state}`,
    },
    { title: 'Last error', dataIndex: 'last_error', render: (v: unknown) => (v ? <Text type="danger">{String(v)}</Text> : '-') },
  ];
  return (
    <SectionPanel
      title={(
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
          <IconCpu size={16} stroke={1.75} style={{ color: 'var(--fg-secondary)' }} />
          <span>Resources and runtime</span>
        </span>
      )}
    >
      <SectionError what="resources" error={resourcesState.error} />
      {portsState.error !== resourcesState.error ? <SectionError what="ports" error={portsState.error} /> : null}
      <Descriptions size="small" column={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>
        <Descriptions.Item label="vCPU">{shape(resources?.vcpu, '')}</Descriptions.Item>
        <Descriptions.Item label="Memory">{shape(resources?.memory_mib, ' MiB')}</Descriptions.Item>
        <Descriptions.Item label="Disk">{shape(resources?.disk_mib, ' MiB')}</Descriptions.Item>
        <Descriptions.Item label="Network rx / tx">
          <span className="space-tabular">
            {observed ? `${formatBytes(observed.network_rx_bytes)} / ${formatBytes(observed.network_tx_bytes)}` : '-'}
          </span>
        </Descriptions.Item>
        <Descriptions.Item label="Observed">
          <When value={observed?.observed_at} nowMs={nowMs} />
        </Descriptions.Item>
        <Descriptions.Item label="Missed node reports">
          <span className="space-tabular">{observed ? observed.missing_publish_count : '-'}</span>
        </Descriptions.Item>
        <Descriptions.Item label="Environment" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>
          {!resources ? unknown : envKeys.length ? (
            <Space size={4} wrap>
              {envKeys.map((key) => (
                <StatusPill key={key} tone="neutral">
                  <span className="space-mono" style={{ fontSize: 11.5 }}>{key}</span>
                </StatusPill>
              ))}
            </Space>
          ) : <Text type="secondary">none</Text>}
        </Descriptions.Item>
        <Descriptions.Item label="Metadata" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>
          {!resources ? unknown : metadata.length ? (
            <Space size={4} wrap>
              {metadata.map(([key, value]) => (
                <StatusPill key={key} tone="neutral">
                  <span className="space-mono" style={{ fontSize: 11.5 }}>{`${key}=${formatMetadataValue(value)}`}</span>
                </StatusPill>
              ))}
            </Space>
          ) : <Text type="secondary">none</Text>}
        </Descriptions.Item>
      </Descriptions>
      <Table
        columns={portColumns}
        dataSource={ports}
        rowKey={(port) => `${port.protocol}:${port.guest_port}`}
        size="small"
        className="compact-table"
        pagination={false}
        scroll={ports.length > 0 ? { x: 420 } : undefined}
        loading={portsState.pending}
        locale={{ emptyText: portsState.error ? 'Could not load ports' : 'No exposed ports' }}
        style={{ marginTop: 12 }}
      />
    </SectionPanel>
  );
}

// How many quarantine events the card lists; the API sends at most 50.
const QUARANTINE_EVENTS_SHOWN = 10;

// The debug route's quarantine section: the open episode, if any, and the
// newest events across episodes. Releases without it send no section, and
// the card is not shown.
export function QuarantineCard({ view, nowMs }: { view: DebugView; nowMs: number }) {
  const { debug } = view;
  // The other cards already show a debug read that is pending or failed.
  if (!debug || debug.quarantine === undefined) return null;
  const quarantine = sectionData(debug?.quarantine);
  const state = sectionState(view, debug?.quarantine);
  const active = quarantine?.active ?? null;
  const history = (quarantine?.history ?? []).slice(0, QUARANTINE_EVENTS_SHOWN);
  const status = quarantineStatus(debug.quarantine, view.error !== null);
  if (status === 'not-quarantined' && history.length === 0) return null;
  const columns: ColumnsType<DebugQuarantineEvent> = [
    { title: 'When', dataIndex: 'occurred_at', width: 96, render: (v: string) => <When value={v} nowMs={nowMs} /> },
    { title: 'Action', dataIndex: 'action', width: 170, render: (v: string) => <StatusPill tone="neutral">{v.replace(/_/g, ' ')}</StatusPill> },
    { title: 'Source', dataIndex: 'source', width: 120 },
    { title: 'Reason', dataIndex: 'reason_code', width: 160, render: (v: string | null) => v ?? '-' },
    {
      title: 'Detail',
      render: (_, event) => (
        <Space orientation="vertical" size={0}>
          {event.message ? <span>{event.message}</span> : null}
          {event.error ? <Text type="danger">{event.error}</Text> : null}
          {event.next_action ? <Text type="secondary">next: {event.next_action}</Text> : null}
          {!event.message && !event.error && !event.next_action ? '-' : null}
        </Space>
      ),
    },
  ];
  return (
    <SectionPanel
      title={(
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
          <IconAlertTriangle size={16} stroke={1.75} style={{ color: status === 'quarantined' ? 'var(--negative-fg)' : 'var(--warning-fg)' }} />
          <span>Quarantine</span>
          {status === 'quarantined' ? <StatusPill tone="negative">quarantined</StatusPill> : null}
          {status === 'not-quarantined' ? <StatusPill tone="neutral">not quarantined</StatusPill> : null}
          {status === 'unknown' ? <StatusPill tone="warning">unknown: not read</StatusPill> : null}
        </span>
      )}
    >
      <SectionError what="quarantine" error={state.error} />
      {active ? (
        <Descriptions size="small" column={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }} style={{ marginBottom: 12 }}>
          <Descriptions.Item label="Reason" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>
            {active.reason_code}{active.reason_message ? `: ${active.reason_message}` : ''}
          </Descriptions.Item>
          <Descriptions.Item label="Entered"><When value={active.entered_at} nowMs={nowMs} /></Descriptions.Item>
          <Descriptions.Item label="From">{active.entered_from_lifecycle ?? '-'}</Descriptions.Item>
          <Descriptions.Item label="Source">{active.source}</Descriptions.Item>
          <Descriptions.Item label="Attempts">
            <span className="space-tabular">{active.attempt_count}</span>
          </Descriptions.Item>
          <Descriptions.Item label="Next action" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>
            {active.next_action}
            {active.next_action_after ? ` after ${new Date(active.next_action_after).toLocaleString()}` : null}
          </Descriptions.Item>
          <Descriptions.Item label="Last node">
            {active.last_observed_node_id ? <span className="space-mono">{active.last_observed_node_id}</span> : '-'}
          </Descriptions.Item>
          <Descriptions.Item label="Updated"><When value={active.updated_at} nowMs={nowMs} /></Descriptions.Item>
          <Descriptions.Item label="Last error" span={{ xs: 1, sm: 2 }}>
            {active.last_error ? <Text type="danger">{active.last_error}</Text> : '-'}
          </Descriptions.Item>
        </Descriptions>
      ) : null}
      <Table
        columns={columns}
        dataSource={history}
        rowKey="id"
        size="small"
        className="compact-table"
        pagination={false}
        scroll={{ x: 640 }}
        locale={{ emptyText: state.error ? 'Could not load quarantine events' : 'No quarantine events' }}
      />
    </SectionPanel>
  );
}

// `LIMIT 200` in the debug route's timeline source
// (`crates/l40_api/api/src/routes/debug/sources/timeline.rs`).
const TIMELINE_CAP = 200;

const TIMELINE_TONES: Record<string, SemanticTone> = {
  sandbox_created: 'info',
  pod_created: 'info',
  pod_terminated: 'warning',
  snapshot_ready: 'positive',
  snapshot_failed: 'negative',
};

export function TimelineCard({ view, nowMs }: { view: DebugView; nowMs: number }) {
  const { debug } = view;
  const events = sortedTimeline(sectionData(debug?.timeline) ?? []);
  // Two events can share a time and kind: the position keeps each key unique.
  const rows = events.map((event, position) => ({ ...event, rowKey: `${event.at}:${event.kind}:${position}` }));
  const timelineState = sectionState(view, debug?.timeline);
  // The debug route returns at most the newest TIMELINE_CAP events.
  const capped = events.length >= TIMELINE_CAP;
  const columns: ColumnsType<DebugTimelineEvent> = [
    { title: 'When', dataIndex: 'at', width: 120, render: (v: string) => <When value={v} nowMs={nowMs} /> },
    {
      title: 'Event',
      dataIndex: 'kind',
      width: 190,
      render: (v: string) => <StatusPill tone={TIMELINE_TONES[v] ?? 'neutral'}>{v}</StatusPill>,
    },
    { title: 'Detail', render: (_, event) => summarizeTimelineDetail(event) || '-' },
  ];
  return (
    <SectionPanel
      title={(
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
          <IconHistory size={16} stroke={1.75} style={{ color: 'var(--fg-secondary)' }} />
          <span>Timeline</span>
        </span>
      )}
      extra={capped ? <Text type="secondary" style={{ fontSize: 12 }}>Newest {TIMELINE_CAP} events; older ones are not shown.</Text> : null}
    >
      <SectionError what="the timeline" error={timelineState.error} />
      <Table
        columns={columns}
        dataSource={rows}
        rowKey="rowKey"
        size="small"
        className="compact-table"
        pagination={tablePagination('events', 10)}
        scroll={{ x: 'max-content' }}
        loading={timelineState.pending}
        locale={{ emptyText: timelineState.error ? 'Could not load the timeline' : 'No events recorded' }}
      />
    </SectionPanel>
  );
}

const OPERATION_TONES: Record<string, SemanticTone> = {
  succeeded: 'positive',
  failed: 'negative',
  canceled: 'neutral',
  expired: 'warning',
  running: 'info',
  queued: 'info',
};

function operationError(op: AdminOperationRecord): string | null {
  if (op.terminal_error === null || op.terminal_error === undefined) return null;
  return typeof op.terminal_error === 'string' ? op.terminal_error : JSON.stringify(op.terminal_error);
}

export function OperationsCard({
  operations,
  more,
  error,
  loaded,
  nowMs,
}: {
  operations: AdminOperationRecord[];
  // More than the newest `operations.length` are recorded.
  more: boolean;
  error: string | null;
  loaded: boolean;
  nowMs: number;
}) {
  // One lookup per distinct user, not one per row.
  const actorIds = useMemo(
    () => actorsToLookUp(operations).sort(),
    [operations],
  );
  const actorEmails = useUserEmails(actorIds);
  const columns: ColumnsType<AdminOperationRecord> = [
    { title: 'Requested', dataIndex: 'created_at', width: 110, render: (v: string) => <When value={v} nowMs={nowMs} /> },
    {
      title: 'Operation',
      dataIndex: 'kind',
      width: 170,
      render: (v: string, op) =>
        op.target_id && !op.target_id.startsWith('sbx_') ? (
          <Tooltip title="Recorded under this sandbox's bare UUID: a fork names its source sandbox that way.">
            <code className="space-mono">{v}</code>
          </Tooltip>
        ) : <code className="space-mono">{v}</code>,
    },
    {
      title: 'State',
      dataIndex: 'state',
      width: 110,
      render: (v: string) => <StatusPill tone={OPERATION_TONES[v] ?? 'neutral'}>{v}</StatusPill>,
    },
    { title: 'Via', dataIndex: 'api_product', width: 84, render: (v: string | null) => v || '-' },
    {
      // Admin-surface creates record the sandbox's owner here, not the
      // operator who issued them; the admin audit log records the operator.
      title: <Tooltip title="The user the operation was recorded for. Creates through the admin API record the sandbox owner.">Recorded for</Tooltip>,
      dataIndex: 'actor_user_id',
      width: 220,
      render: (v: string | null, op) => <UserAnchor userId={v} email={op.actor_email ?? (v ? actorEmails.get(v) : null)} />,
    },
    { title: 'Attempts', dataIndex: 'attempts', width: 84, render: (v: number) => <span className="space-tabular">{v}</span> },
    {
      title: 'Result',
      render: (_, op) => {
        const failure = operationError(op);
        return failure ? <Text type="danger">{op.terminal_error_code ? `${op.terminal_error_code}: ` : ''}{failure}</Text> : op.progress_message || '-';
      },
    },
  ];
  return (
    <SectionPanel
      dataSection="operations"
      title={(
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
          <IconDatabase size={16} stroke={1.75} style={{ color: 'var(--fg-secondary)' }} />
          <span>Recent operations</span>
        </span>
      )}
      extra={(
        <Text type="secondary" style={{ fontSize: 12 }}>
          {more ? `Newest ${operations.length} shown; older ones exist. ` : ''}
          Finished operations are removed 7 days after they were requested; unfinished ones are kept.
        </Text>
      )}
    >
      {error ? <Alert type="warning" showIcon title={`Could not load operations: ${error}`} style={{ marginBottom: 12 }} /> : null}
      <Table
        columns={columns}
        dataSource={operations}
        rowKey="id"
        size="small"
        className="compact-table"
        pagination={tablePagination('operations', 10)}
        scroll={{ x: 960 }}
        loading={!loaded && !error}
        locale={{ emptyText: error ? 'Could not load operations' : 'No operations recorded' }}
      />
    </SectionPanel>
  );
}

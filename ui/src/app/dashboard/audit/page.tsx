import { useEffect, useMemo, useRef, useState } from 'react';
import { Link } from 'wouter';
import { Alert, Button, Checkbox, Input, Select, Space, Spin, Table, Tooltip, Typography } from 'antd';
import { IconRefresh, IconSearch } from '@tabler/icons-react';
import type { ColumnsType } from 'antd/es/table';

import { PageHeader, SectionPanel, StatusPill, type SemanticTone } from '@/components/ui-primitives';
import { useRecordPage } from '@/components/responsive-records';
import { adminApi } from '@/lib/api';
import { publicSandboxIdFromAny } from '@/lib/sandbox-id';

const { Text } = Typography;

// `GET /admin/api/v1/audit-events`: one row per admin API request other than
// GET, HEAD and OPTIONS that passed the operator check, whatever its status,
// newest first, at most 250 (`admin_request_should_persist_audit_event`).
interface AuditEvent {
  id: string;
  actor_user_id: string | null;
  actor_org_id: string | null;
  actor_email: string | null;
  target_org_id?: string | null;
  target_type?: string | null;
  target_id?: string | null;
  target_user_id?: string | null;
  method: string;
  path: string;
  status_code: number;
  success: boolean;
  duration_ms: number;
  created_at: string;
}

const HTTP_METHODS = ['ALL', 'POST', 'PUT', 'PATCH', 'DELETE', 'GET'] as const;
type MethodFilter = (typeof HTTP_METHODS)[number];

function methodTone(method: string): SemanticTone {
  switch (method.toUpperCase()) {
    case 'DELETE':
      return 'negative';
    case 'POST':
      return 'info';
    case 'PUT':
      return 'warning';
    case 'GET':
      return 'neutral';
    default:
      return 'neutral';
  }
}

function formatCoveredSpan(events: AuditEvent[]): string | null {
  if (events.length < 2) return null;
  let minMs = Infinity;
  let maxMs = -Infinity;
  for (const event of events) {
    const ms = Date.parse(event.created_at);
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

function targetHref(type: string, id: string): string | null {
  switch (type.toLowerCase()) {
    case 'sandbox':
    case 'sandboxes':
      return `/dashboard/sandboxes/${publicSandboxIdFromAny(id)}`;
    case 'node':
    case 'nodes':
      return `/dashboard/nodes/${encodeURIComponent(id)}`;
    case 'org':
    case 'orgs':
    case 'organization':
      return `/dashboard/orgs/${encodeURIComponent(id)}`;
    case 'user':
    case 'users':
      return `/dashboard/users/${encodeURIComponent(id)}`;
    case 'template':
    case 'templates':
      return `/dashboard/templates/${encodeURIComponent(id)}`;
    default:
      return null;
  }
}

function renderAuditTarget(event: AuditEvent) {
  const type = event.target_type?.trim() || null;
  const id = event.target_id?.trim() || null;

  if (type && id) {
    const href = targetHref(type, id);
    const label = type.toLowerCase() === 'sandbox' ? publicSandboxIdFromAny(id) : id;
    return (
      <Space size={6} wrap>
        <StatusPill tone="neutral">{type}</StatusPill>
        {href ? (
          <Link href={href} style={{ overflowWrap: 'anywhere', wordBreak: 'break-word' }}>
            <code className="space-mono" style={{ fontSize: 'var(--type-caption)' }}>{label}</code>
          </Link>
        ) : (
          <code className="space-mono" style={{ fontSize: 'var(--type-caption)', overflowWrap: 'anywhere' }}>{label}</code>
        )}
      </Space>
    );
  }

  if (event.target_user_id) {
    return (
      <Space size={6} wrap>
        <StatusPill tone="neutral">user</StatusPill>
        <Link href={`/dashboard/users/${encodeURIComponent(event.target_user_id)}`}>
          <code className="space-mono" style={{ fontSize: 'var(--type-caption)' }}>{event.target_user_id}</code>
        </Link>
      </Space>
    );
  }

  if (event.target_org_id) {
    return (
      <Space size={6} wrap>
        <StatusPill tone="neutral">org</StatusPill>
        <Link href={`/dashboard/orgs/${encodeURIComponent(event.target_org_id)}`}>
          <code className="space-mono" style={{ fontSize: 'var(--type-caption)' }}>{event.target_org_id}</code>
        </Link>
      </Space>
    );
  }

  if (type || id) {
    return (
      <code className="space-mono" style={{ fontSize: 'var(--type-caption)', overflowWrap: 'anywhere' }}>
        {[type, id].filter(Boolean).join(':')}
      </code>
    );
  }

  return <Text type="secondary">-</Text>;
}

export default function AuditPage() {
  const [events, setEvents] = useState<AuditEvent[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [limit, setLimit] = useState(250);
  const [query, setQuery] = useState('');
  const [methodFilter, setMethodFilter] = useState<MethodFilter>('ALL');
  const [failuresOnly, setFailuresOnly] = useState(false);
  // Only the newest request may write its answer.
  const request = useRef(0);

  const load = () => {
    const current = ++request.current;
    setLoading(true);
    adminApi
      .get<{ events: AuditEvent[] }>(`/v1/audit-events?limit=${limit}`)
      .then((body) => {
        if (current !== request.current) return;
        setEvents(body.events);
        setError(null);
      })
      .catch((err: unknown) => {
        if (current !== request.current) return;
        setError(err instanceof Error ? err.message : 'Failed to load audit events');
      })
      .finally(() => {
        if (current === request.current) setLoading(false);
      });
  };

  useEffect(() => {
    setEvents([]);
    setError(null);
    load();
  }, [limit]);

  const failedCount = useMemo(
    () => events.filter((e) => !e.success).length,
    [events],
  );
  const coveredSpan = useMemo(() => formatCoveredSpan(events), [events]);

  // The API has no filters, so filter the loaded page client-side.
  const needle = query.trim().toLowerCase();
  const rows = useMemo(() => {
    return events.filter((e) => {
      if (failuresOnly && e.success) return false;
      if (methodFilter !== 'ALL' && e.method.toUpperCase() !== methodFilter) return false;
      if (!needle) return true;
      return [
        e.actor_email,
        e.actor_user_id,
        e.method,
        e.path,
        String(e.status_code),
        e.target_type,
        e.target_id,
        e.target_org_id,
        e.target_user_id,
      ].some((v) => v?.toLowerCase().includes(needle));
    });
  }, [events, failuresOnly, methodFilter, needle]);
  const page = useRecordPage(rows, 'events');

  const columns: ColumnsType<AuditEvent> = [
    {
      title: 'When & actor',
      dataIndex: 'actor_email',
      width: 210,
      render: (v: string | null, e) => (
        <div style={{ overflowWrap: 'anywhere' }}>
          <Tooltip title={e.created_at}>
            <time dateTime={e.created_at} className="space-tabular" style={{ display: 'block', fontSize: 'var(--type-caption)' }}>
              {new Date(e.created_at).toLocaleString()}
            </time>
          </Tooltip>
          {e.actor_user_id ? (
            <Link href={`/dashboard/users/${e.actor_user_id}`}>
              {v || e.actor_user_id}
            </Link>
          ) : (v || '-')}
        </div>
      ),
    },
    {
      title: 'Target',
      key: 'target',
      width: 240,
      render: (_, e) => renderAuditTarget(e),
    },
    {
      title: 'Method',
      dataIndex: 'method',
      width: 88,
      render: (v: string) => (
        <StatusPill tone={methodTone(v)}>
          <span className="space-mono">{v}</span>
        </StatusPill>
      ),
    },
    {
      title: 'Path',
      dataIndex: 'path',
      render: (v: string) => (
        <code className="space-mono" style={{ overflowWrap: 'anywhere', fontSize: 'var(--type-caption)' }}>
          {v}
        </code>
      ),
    },
    {
      title: 'Status & duration',
      dataIndex: 'status_code',
      width: 100,
      align: 'right',
      render: (v: number, e) => (
        <div className="space-tabular">
          <StatusPill tone={e.success ? 'positive' : 'negative'}>{v}</StatusPill>
          <div style={{ fontSize: 'var(--type-caption)', color: 'var(--fg-secondary)' }}>{e.duration_ms} ms</div>
        </div>
      ),
    },
  ];

  const hasFilter = Boolean(needle || methodFilter !== 'ALL' || failuresOnly);
  const windowSummary = events.length > 0
    ? `${events.length} newest writes${coveredSpan ? ` spanning ${coveredSpan}` : ''}`
    : null;

  return (
    <div>
      <PageHeader
        title="Audit Log"
        subtitle="Immutable record of operator actions and control-plane mutations"
        actions={
          <Tooltip title="Refresh audit log">
            <Button
              shape="circle"
              icon={<IconRefresh size={16} stroke={1.75} />}
              onClick={load}
              loading={loading}
              aria-label="Refresh audit log"
            />
          </Tooltip>
        }
      />

      <div className="space-filter-bar">
        <Input
          allowClear
          prefix={<IconSearch size={15} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} />}
          placeholder="Search actor, target, method, path, or status"
          aria-label="Search audit events"
          value={query}
          onChange={(e) => { setQuery(e.target.value); page.resetPage(); }}
          style={{ width: 340, maxWidth: '100%' }}
        />
        <Select<MethodFilter>
          value={methodFilter}
          onChange={(value) => { setMethodFilter(value); page.resetPage(); }}
          style={{ width: 130 }}
          aria-label="HTTP method"
          options={HTTP_METHODS.map((m) => ({
            value: m,
            label: m === 'ALL' ? 'All methods' : m,
          }))}
        />
        <Checkbox
          checked={failuresOnly}
          onChange={(e) => { setFailuresOnly(e.target.checked); page.resetPage(); }}
        >
          Failures only{failedCount > 0 ? ` (${failedCount})` : ''}
        </Checkbox>
        <Select
          value={limit}
          onChange={setLimit}
          style={{ width: 135 }}
          aria-label="Limit"
          options={[50, 100, 250].map((n) => ({ value: n, label: `Newest ${n}` }))}
        />
        {windowSummary ? (
          <Text type="secondary" className="space-tabular" style={{ marginLeft: 'auto', fontSize: 'var(--type-compact)' }}>
            {hasFilter ? `${rows.length} matching · ` : ''}{windowSummary}
          </Text>
        ) : null}
      </div>

      {error ? (
        <Alert
          type="error"
          showIcon
          title={events.length ? `${error}. The rows below are from the previous load.` : error}
          action={<Button size="small" loading={loading} onClick={load}>Retry</Button>}
          style={{ marginBottom: 14 }}
        />
      ) : null}

      <SectionPanel noPadding>
        {(() => {
          const emptyMsg = error && events.length === 0 ? 'Not loaded' : hasFilter ? 'No events match' : 'No audit events';
          return (
            <section
              ref={page.results}
              tabIndex={-1}
              className="space-admin-collection"
              data-compact-at="activity"
              aria-label="Audit results"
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
                  locale={{ emptyText: loading ? null : emptyMsg }}
                />
              </div>
              <div className="space-mobile-only">
                {loading && rows.length === 0 ? (
                  <div style={{ padding: 28, textAlign: 'center' }}><Spin /></div>
                ) : rows.length === 0 ? (
                  <div className="space-table-empty">{emptyMsg}</div>
                ) : (
                  <div className="space-mobile-list">
                    {page.rows.map((e) => (
                      <div key={e.id} className="space-mobile-row">
                        <div className="space-mobile-row-head">
                          <div style={{ display: 'flex', alignItems: 'center', gap: 6, minWidth: 0, flexWrap: 'wrap' }}>
                            <StatusPill tone={methodTone(e.method)}>
                              <span className="space-mono">{e.method}</span>
                            </StatusPill>
                            <StatusPill tone={e.success ? 'positive' : 'negative'}>
                              <span className="space-tabular">{e.status_code}</span>
                            </StatusPill>
                          </div>
                          <span className="space-tabular" style={{ fontSize: 'var(--type-caption)', color: 'var(--fg-tertiary)' }}>
                            {e.duration_ms} ms
                          </span>
                        </div>
                        <code className="space-mono" style={{ fontSize: 'var(--type-caption)', overflowWrap: 'anywhere', wordBreak: 'break-word' }}>
                          {e.path}
                        </code>
                        {renderAuditTarget(e)}
                        <div className="space-mobile-row-meta">
                          {e.actor_user_id ? (
                            <Link href={`/dashboard/users/${e.actor_user_id}`} style={{ overflowWrap: 'anywhere', wordBreak: 'break-word' }}>
                              {e.actor_email || e.actor_user_id}
                            </Link>
                          ) : (
                            <span>{e.actor_email || '-'}</span>
                          )}
                          <span className="space-tabular">{new Date(e.created_at).toLocaleString()}</span>
                        </div>
                      </div>
                    ))}
                  </div>
                )}
              </div>
              {page.pager}
            </section>
          );
        })()}
      </SectionPanel>
    </div>
  );
}

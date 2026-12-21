import { useEffect, useRef, useState } from 'react';
import { Link, useParams, useSearchParams } from 'wouter';
import {
  Alert,
  App,
  Button,
  Descriptions,
  Form,
  Input,
  Space,
  Switch,
  Table,
  Tooltip,
  Typography,
} from 'antd';
import {
  IconBox,
  IconChevronDown,
  IconChevronLeft,
  IconChevronRight,
  IconChevronUp,
  IconDeviceFloppy,
  IconKey,
  IconLock,
  IconRefresh,
  IconShieldCheck,
  IconUsers,
} from '@tabler/icons-react';
import type { ColumnsType } from 'antd/es/table';

import { ApiKeyCard, apiKeyColumns } from '@/components/api-key-columns';
import LoadFailureResult from '@/components/load-failure-result';
import { ResponsiveRecords } from '@/components/responsive-records';
import { SectionTabs } from '@/components/section-tabs';
import { MetricCard, PageHeader, SectionPanel, StatusPill, stackColumns, type SemanticTone } from '@/components/ui-primitives';
import { adminApi } from '@/lib/api';
import { useAuth } from '@/lib/auth';
import { loadFailureFrom, type LoadFailure } from '@/lib/load-failure';
import { brandingRefusal } from '@/lib/org-branding';
import { publicSandboxIdFromAny } from '@/lib/sandbox-id';
import {
  FIRST_PAGE,
  nextPage,
  pageCursor,
  parseSandboxListResponse,
  previousPage,
  type PagePosition,
} from '@/lib/sandbox-list';
import { useCuriosityTheme } from '@/lib/theme';
import { ApiKeyMetadata, Organization, OrgMasterKey, Sandbox, User } from '@/lib/types';
import { roleLabels } from '@/lib/userRoles';

const { Text } = Typography;

const BYOK_VOLUME_SWITCH = 'SPACE_BYOK_VOLUME_ENCRYPTION';
const BYOK_SHARED = 'The same flag is shared with credential encryption.';
const BYOK_EXISTING = 'Existing sandboxes keep the encryption they were created with.';
const BYOK_ENABLE_TEXT = `New sandboxes in this organization run on encrypted volumes keyed through the external provider only where the cluster also enables BYOK volume encryption (${BYOK_VOLUME_SWITCH}); those never come from a warm pool. A fork keeps its source's encryption: forks of the organization's encrypted sandboxes stay encrypted whatever that setting, and forks of its unencrypted sandboxes are refused. Whatever that setting, new sandboxes are not given a warm-pool slot at create admission. ${BYOK_SHARED} ${BYOK_EXISTING}`;
const BYOK_DISABLE_TEXT = `New sandboxes in this organization are created without volume encryption, and forks of its encrypted sandboxes are refused. ${BYOK_SHARED} ${BYOK_EXISTING} Encrypted ones can still start and restore.`;
const BYOK_CARD_TEXT = `When enabled, and the cluster enables BYOK volume encryption (${BYOK_VOLUME_SWITCH}), newly created sandboxes that are not forks run on encrypted volumes keyed through the configured external provider and never come from a warm pool. A fork keeps its source's encryption. With the flag on, whatever that setting, new sandboxes are not given a warm-pool slot at create admission and a fork's source must be encrypted; with it off, a fork's source must be unencrypted. ${BYOK_SHARED} ${BYOK_EXISTING}`;
const ORG_SANDBOX_PAGE_SIZE = 50;

type OrgTab = 'members' | 'sandboxes' | 'settings';
const VALID_TABS: OrgTab[] = ['members', 'sandboxes', 'settings'];

function formatDate(value: string): string {
  return new Date(value).toLocaleString();
}

function sandboxStatusTone(status: string | null): SemanticTone {
  switch ((status ?? '').toLowerCase()) {
    case 'running':
    case 'ready':
      return 'positive';
    case 'starting':
    case 'creating':
    case 'pending':
    case 'suspended':
    case 'pausing':
      return 'warning';
    case 'failed':
    case 'error':
      return 'negative';
    default:
      return 'neutral';
  }
}

export default function OrgDetailPage() {
  const { message, modal } = App.useApp();
  const { primaryColor: defaultPrimaryColor } = useCuriosityTheme();
  const { id } = useParams<{ id: string }>();
  const [searchParams, setSearchParams] = useSearchParams();
  const { org: authOrg, cluster, refreshOrg } = useAuth();
  const [org, setOrg] = useState<Organization | null>(null);
  const [users, setUsers] = useState<User[] | null>(null);
  const [usersError, setUsersError] = useState<string | null>(null);
  const [sandboxes, setSandboxes] = useState<Sandbox[] | null>(null);
  const [sandboxesLoading, setSandboxesLoading] = useState(false);
  const [sandboxesError, setSandboxesError] = useState<string | null>(null);
  const [sandboxPosition, setSandboxPosition] = useState<PagePosition>(FIRST_PAGE);
  const [sandboxNextCursor, setSandboxNextCursor] = useState<string | null>(null);
  const [sandboxListSampled, setSandboxListSampled] = useState(false);
  const sandboxRequest = useRef(0);
  const committedSandboxPosition = useRef<PagePosition | null>(null);
  const [masterKey, setMasterKey] = useState<OrgMasterKey | null>(null);
  const [apiKeys, setApiKeys] = useState<ApiKeyMetadata[] | null>(null);
  const [apiKeysError, setApiKeysError] = useState<string | null>(null);
  const [byokSaving, setByokSaving] = useState(false);
  const [byokDetailsOpen, setByokDetailsOpen] = useState(false);
  const [loadError, setLoadError] = useState<LoadFailure | null>(null);
  const [attempt, setAttempt] = useState(0);
  const [saving, setSaving] = useState(false);
  const [brandingError, setBrandingError] = useState<string | null>(null);
  const [form] = Form.useForm();
  const themePrimary = Form.useWatch('theme_primary', form);
  const themeSecondary = Form.useWatch('theme_secondary', form);
  const logoUrl = Form.useWatch('logo_url', form);

  const rawTab = searchParams.get('tab');
  const activeTab: OrgTab = VALID_TABS.includes(rawTab as OrgTab) ? (rawTab as OrgTab) : 'members';

  const handleTabChange = (key: string) => {
    setSearchParams((prev) => {
      const next = new URLSearchParams(prev);
      next.set('tab', key);
      return next;
    });
  };

  const errorText = (err: unknown, fallback: string) => (err instanceof Error && err.message ? err.message : fallback);

  const loadSandboxesPage = (position: PagePosition) => {
    const requestId = ++sandboxRequest.current;
    const cursor = pageCursor(position);
    const committed = committedSandboxPosition.current;
    const isRefresh =
      committed !== null &&
      committed.index === position.index &&
      pageCursor(committed) === cursor;
    setSandboxPosition(position);
    setSandboxesLoading(true);
    setSandboxesError(null);
    const params = new URLSearchParams({
      cursor,
      org_id: id,
      limit: String(ORG_SANDBOX_PAGE_SIZE),
    });
    adminApi
      .get<unknown>(`/v1/sandboxes?${params.toString()}`)
      .then((raw) => {
        if (requestId !== sandboxRequest.current) return;
        const parsed = parseSandboxListResponse(raw);
        if (position.index > 0 && parsed.mode === 'sampled') {
          throw new Error('API answered in an older format without cursor support; retry to load this page');
        }
        const own = parsed.sandboxes.filter((sandbox) => sandbox.resource_type === 'sandbox' && sandbox.org_id === id);
        committedSandboxPosition.current = position;
        setSandboxes(own);
        setSandboxPosition(position);
        setSandboxNextCursor(parsed.mode === 'paged' ? parsed.nextCursor : null);
        setSandboxListSampled(parsed.mode === 'sampled');
      })
      .catch((err: unknown) => {
        if (requestId !== sandboxRequest.current) return;
        if (!isRefresh) {
          committedSandboxPosition.current = null;
          setSandboxes(null);
          setSandboxNextCursor(null);
          setSandboxListSampled(false);
        }
        setSandboxesError(errorText(err, 'Failed to load sandboxes'));
      })
      .finally(() => {
        if (requestId === sandboxRequest.current) setSandboxesLoading(false);
      });
  };

  const usersRequest = useRef(0);
  const apiKeysRequest = useRef(0);

  const loadUsers = () => {
    const requestId = ++usersRequest.current;
    setUsers(null);
    setUsersError(null);
    adminApi
      .get<User[]>(`/v1/orgs/${id}/users`)
      .then((list) => {
        if (requestId === usersRequest.current) setUsers(list);
      })
      .catch((err: unknown) => {
        if (requestId === usersRequest.current) {
          setUsersError(errorText(err, 'Failed to load users'));
        }
      });
  };

  const loadApiKeys = () => {
    const requestId = ++apiKeysRequest.current;
    setApiKeys(null);
    setApiKeysError(null);
    adminApi
      .get<ApiKeyMetadata[]>(`/v1/orgs/${id}/api-keys`)
      .then((list) => {
        if (requestId === apiKeysRequest.current) setApiKeys(list);
      })
      .catch((err: unknown) => {
        if (requestId === apiKeysRequest.current) {
          setApiKeysError(errorText(err, 'Failed to load API keys'));
        }
      });
  };

  useEffect(() => {
    setLoadError(null);
    // Reset lazy sandbox state when switching orgs or explicitly refreshing.
    sandboxRequest.current += 1;
    committedSandboxPosition.current = null;
    setSandboxes(null);
    setSandboxesError(null);
    setSandboxesLoading(false);
    setSandboxPosition(FIRST_PAGE);
    setSandboxNextCursor(null);
    setSandboxListSampled(false);

    adminApi
      .get<Organization>(`/v1/orgs/${id}`)
      .then((o) => {
        setOrg(o);
        loadApiKeys();
        form.setFieldsValue({
          theme_primary: o.theme_primary || '',
          theme_secondary: o.theme_secondary || '',
          logo_url: o.logo_url || '',
        });
      })
      .catch((err: unknown) => setLoadError(loadFailureFrom(err, 'Failed to load organization')));
    loadUsers();
    adminApi.get<OrgMasterKey | null>(`/v1/orgs/${id}/master-key`).then(setMasterKey).catch(() => {});
  }, [id, attempt]);

  // Lazily load cursor-paged sandboxes only when the Sandboxes tab is active.
  useEffect(() => {
    if (activeTab === 'sandboxes' && sandboxes === null && !sandboxesLoading && !sandboxesError) {
      loadSandboxesPage(FIRST_PAGE);
    }
  }, [activeTab, id, attempt, sandboxes, sandboxesLoading, sandboxesError]);

  const sandboxMetricValue = sandboxesError
    ? 'Error'
    : sandboxes !== null
      ? `${sandboxes.length}${sandboxNextCursor ? '+' : ''}`
      : 'Open tab';
  const sandboxMetricMeta = sandboxesError
    ? 'Failed to load page'
    : sandboxes !== null
      ? `Page ${sandboxPosition.index + 1} (${ORG_SANDBOX_PAGE_SIZE}/page cursor-paged)`
      : 'Lazy-loaded · cursor-paged';

  const handleSave = async (values: { theme_primary?: string; theme_secondary?: string; logo_url?: string }) => {
    setSaving(true);
    try {
      const updated = await adminApi.patch<Organization>(`/v1/orgs/${id}`, {
        theme_primary: values.theme_primary || null,
        theme_secondary: values.theme_secondary || null,
        logo_url: values.logo_url || null,
      });
      setOrg(updated);
      if (authOrg && updated.id === authOrg.id) {
        refreshOrg(updated);
      }
      setBrandingError(null);
      message.success('Branding saved');
    } catch (err) {
      const refusal = brandingRefusal(err);
      if (refusal) {
        setBrandingError(refusal.message);
        if (refusal.field) form.setFields([{ name: refusal.field, errors: [refusal.message] }]);
      } else {
        message.error(err instanceof Error ? err.message : 'Failed to save branding');
      }
    } finally {
      setSaving(false);
    }
  };

  const confirmByokToggle = (checked: boolean) => {
    modal.confirm({
      title: checked ? `Enable BYOK encryption for ${org?.name}?` : `Disable BYOK encryption for ${org?.name}?`,
      content: checked ? BYOK_ENABLE_TEXT : BYOK_DISABLE_TEXT,
      okText: checked ? 'Enable BYOK' : 'Disable BYOK',
      onOk: () => handleByokToggle(checked),
    });
  };

  const handleByokToggle = async (checked: boolean) => {
    setByokSaving(true);
    try {
      const updated = await adminApi.patch<Organization>(`/v1/orgs/${id}`, {
        byok_enabled: checked,
      });
      setOrg(updated);
      message.success(checked ? 'BYOK enabled' : 'BYOK disabled');
    } catch (err) {
      message.error(err instanceof Error ? err.message : 'Failed to update BYOK setting');
    } finally {
      setByokSaving(false);
    }
  };

  const userColumns: ColumnsType<User> = [
    {
      title: 'Name',
      dataIndex: 'display_name',
      render: (name: string, record) => <Link href={`/dashboard/users/${record.id}`}>{name}</Link>,
    },
    {
      title: 'Email',
      dataIndex: 'email',
      render: (email: string) => <span style={{ overflowWrap: 'anywhere' }}>{email}</span>,
    },
    {
      title: 'Role',
      dataIndex: 'role',
      width: 170,
      render: (role: User['role']) => (
        <StatusPill tone={role === 'organization_admin' ? 'info' : 'neutral'}>
          {roleLabels[role] ?? role}
        </StatusPill>
      ),
    },
    {
      title: 'Sandboxes',
      align: 'right',
      width: 146,
      render: (_, record) => (
        <Link href={`/dashboard/sandboxes?org=${id}&user=${record.id}`} style={{ fontSize: 'var(--type-compact)' }}>
          View sandboxes
        </Link>
      ),
    },
  ];

  const keyColumns = apiKeyColumns(apiKeys ?? []);
  const usersEmpty = usersError ? 'Not loaded' : users === null ? 'Loading...' : 'No users in this organization';
  const keysEmpty = apiKeysError ? 'Not loaded' : 'No API keys';

  if (loadError) {
    return (
      <LoadFailureResult
        failure={loadError}
        noun="organization"
        id={id}
        backHref="/dashboard/orgs"
        backLabel="Organizations"
        onRetry={() => setAttempt((value) => value + 1)}
      />
    );
  }

  if (!org) return null;

  const isManager = org.id === cluster?.managing_org_id;
  const previewPrimary = themePrimary || defaultPrimaryColor;
  const previewSecondary = themeSecondary || '#F0F0F0';
  const previewLogo = (logoUrl ?? org.logo_url) || '';

  return (
    <div>
      <PageHeader
        backHref="/dashboard/orgs"
        backLabel="Organizations"
        title={org.name}
        subtitle={
          <span style={{ display: 'flex', flexWrap: 'wrap', gap: '4px 12px', overflowWrap: 'anywhere' }}>
            <code className="space-mono">{org.slug}</code>
            <Text className="space-mono" copyable style={{ fontSize: 'var(--type-caption)', color: 'var(--fg-secondary)' }}>
              {org.id}
            </Text>
          </span>
        }
        meta={
          <Space size={8} wrap>
            {isManager ? (
              <StatusPill tone="warning" icon={<IconShieldCheck size={13} stroke={1.75} />}>
                Cluster manager
              </StatusPill>
            ) : null}
            <StatusPill
              tone={org.byok_enabled ? 'info' : 'neutral'}
              icon={<IconLock size={13} stroke={1.75} />}
            >
              {org.byok_enabled ? 'BYOK enabled' : 'Standard encryption'}
            </StatusPill>
          </Space>
        }
        actions={
          <Tooltip title="Refresh organization">
            <Button
              shape="circle"
              icon={<IconRefresh size={16} stroke={1.75} />}
              onClick={() => setAttempt((v) => v + 1)}
              aria-label="Refresh organization"
            />
          </Tooltip>
        }
      />

      <div
        className="space-metric-strip"
        style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 160px), 1fr))' }}
      >
        <MetricCard
          label="Users"
          value={users ? users.length : usersError ? 'Error' : '...'}
          tone={usersError ? 'negative' : 'neutral'}
          meta="Organization members"
          icon={<IconUsers size={15} stroke={1.75} />}
          onClick={() => handleTabChange('members')}
        />
        <MetricCard
          label="Sandboxes"
          value={sandboxMetricValue}
          tone={sandboxesError ? 'negative' : 'neutral'}
          meta={sandboxMetricMeta}
          icon={<IconBox size={15} stroke={1.75} />}
          onClick={() => handleTabChange('sandboxes')}
        />
        <MetricCard
          label="API Keys"
          value={apiKeys ? apiKeys.length : apiKeysError ? 'Error' : '...'}
          tone={apiKeysError ? 'negative' : 'neutral'}
          meta="Active organization credentials"
          icon={<IconKey size={15} stroke={1.75} />}
          onClick={() => handleTabChange('members')}
        />
      </div>

      <SectionTabs
        tabBarGutter={20}
        activeKey={activeTab}
        onChange={handleTabChange}
        items={[
          {
            key: 'members',
            label: 'Members & Keys',
            children: (
              <div style={{ display: 'flex', flexDirection: 'column', gap: 16 }}>
                <SectionPanel
                  title={`Users (${users ? users.length : usersError ? 'not loaded' : '...'})`}
                  subtitle={
                    users
                      ? `${users.length} organization ${users.length === 1 ? 'member' : 'members'}`
                      : usersError
                        ? 'Could not load organization members'
                        : 'Loading organization members...'
                  }
                  extra={<Link href={`/dashboard/sandboxes?org=${org.id}`}>Browse org sandboxes</Link>}
                  noPadding
                >
                  {usersError ? (
                    <div style={{ padding: '12px 16px 0' }}>
                      <Alert
                        type="error"
                        showIcon
                        title={`Could not load users: ${usersError}`}
                        action={
                          <Button size="small" onClick={loadUsers}>
                            Retry
                          </Button>
                        }
                      />
                    </div>
                  ) : null}
                  <ResponsiveRecords
                    narrow
                    loading={users === null && !usersError}
                    cards={() => users?.length ? users.map((member) => (
                      <div key={member.id} className="space-mobile-row" style={{ gap: 4, overflowWrap: 'anywhere' }}>
                        <Link href={`/dashboard/users/${member.id}`} style={{ fontWeight: 600 }}>
                          {member.display_name || member.email}
                        </Link>
                        {member.display_name ? (
                          <span style={{ color: 'var(--fg-secondary)', fontSize: 'var(--type-compact)' }}>{member.email}</span>
                        ) : null}
                        <div className="space-mobile-row-meta" style={{ justifyContent: 'space-between' }}>
                          <StatusPill tone={member.role === 'organization_admin' ? 'info' : 'neutral'}>
                            {roleLabels[member.role] ?? member.role}
                          </StatusPill>
                          <Link href={`/dashboard/sandboxes?org=${id}&user=${member.id}`}>View sandboxes</Link>
                        </div>
                      </div>
                    )) : <div className="space-table-empty">{usersEmpty}</div>}
                  >
                    <Table
                      className="compact-table"
                      columns={userColumns}
                      dataSource={users ?? []}
                      loading={users === null && !usersError}
                      rowKey="id"
                      size="small"
                      scroll={{ x: 640 }}
                      pagination={false}
                      locale={{ emptyText: usersEmpty }}
                      summary={users ? () => (
                        <Table.Summary.Row>
                          <Table.Summary.Cell index={0} colSpan={4}>
                            <span className="space-tabular" style={{ fontWeight: 500 }}>
                              Total ({users.length} {users.length === 1 ? 'user' : 'users'})
                            </span>
                          </Table.Summary.Cell>
                        </Table.Summary.Row>
                      ) : undefined}
                    />
                  </ResponsiveRecords>
                </SectionPanel>

                <SectionPanel
                  title={`API keys (${apiKeys ? apiKeys.length : apiKeysError ? 'not loaded' : '...'})`}
                  extra={<Link href={`/dashboard/api-keys?org=${org.id}`}>Manage API keys</Link>}
                  noPadding
                >
                  {apiKeysError ? (
                    <div style={{ padding: '12px 16px 0' }}>
                      <Alert
                        type="error"
                        showIcon
                        title={`Could not load API keys: ${apiKeysError}`}
                        action={
                          <Button size="small" onClick={loadApiKeys}>
                            Retry
                          </Button>
                        }
                      />
                    </div>
                  ) : null}
                  <ResponsiveRecords
                    loading={apiKeys === null && !apiKeysError}
                    cards={() => apiKeys?.length ? apiKeys.map((key) => (
                      <ApiKeyCard key={key.id} item={key} />
                    )) : <div className="space-table-empty">{keysEmpty}</div>}
                  >
                    <Table
                      className="compact-table"
                      size="small"
                      rowKey="id"
                      dataSource={apiKeys ?? []}
                      loading={apiKeys === null && !apiKeysError}
                      pagination={false}
                      tableLayout="fixed"
                      scroll={{ x: 896 }}
                      locale={{ emptyText: keysEmpty }}
                      columns={keyColumns}
                    />
                  </ResponsiveRecords>
                </SectionPanel>
              </div>
            ),
          },
          {
            key: 'sandboxes',
            label: 'Sandboxes',
            children: (() => {
              const prevPos = previousPage(sandboxPosition);
              const nextPos = nextPage(sandboxPosition, sandboxNextCursor);
              const pageNum = sandboxPosition.index + 1;
              return (
                <SectionPanel
                  title={`Sandboxes · Page ${pageNum}`}
                  subtitle={
                    sandboxListSampled
                      ? `Showing newest ${ORG_SANDBOX_PAGE_SIZE} sandboxes`
                      : `Cursor-paged (${ORG_SANDBOX_PAGE_SIZE} per page)`
                  }
                  extra={
                    <Space size={12} wrap>
                      <Button
                        size="small"
                        icon={<IconRefresh size={14} stroke={1.75} />}
                        loading={sandboxesLoading}
                        onClick={() => loadSandboxesPage(sandboxPosition)}
                      >
                        Refresh page
                      </Button>
                      <Link href={`/dashboard/sandboxes?org=${org.id}`}>Open in Sandboxes</Link>
                    </Space>
                  }
                  noPadding
                >
                  {sandboxesError ? (
                    <div style={{ padding: '12px 16px 0' }}>
                      <Alert
                        type="error"
                        showIcon
                        title={`Could not load sandboxes: ${sandboxesError}`}
                        action={
                          <Button size="small" onClick={() => loadSandboxesPage(sandboxPosition)}>
                            Retry
                          </Button>
                        }
                      />
                    </div>
                  ) : null}
                  <Table
                    className="compact-table space-stacked-table"
                    size="small"
                    rowKey="id"
                    dataSource={sandboxes ?? []}
                    loading={sandboxesLoading}
                    scroll={{ x: 640 }}
                    pagination={false}
                    locale={{ emptyText: sandboxesError ? 'Not loaded' : 'No sandboxes on this page' }}
                    columns={stackColumns<Sandbox>([
                      {
                        title: 'Sandbox',
                        dataIndex: 'id',
                        render: (sid: string, row) => (
                          <Link href={`/dashboard/sandboxes/${publicSandboxIdFromAny(sid)}`}>
                            {row.name || publicSandboxIdFromAny(sid)}
                          </Link>
                        ),
                      },
                      {
                        title: 'State',
                        dataIndex: 'status',
                        width: 130,
                        render: (v: string | null) => (
                          <StatusPill tone={sandboxStatusTone(v)}>{v || 'unknown'}</StatusPill>
                        ),
                      },
                      {
                        title: 'Template',
                        dataIndex: 'template',
                        render: (v: string | null) => (v ? <code className="space-mono">{v}</code> : '-'),
                      },
                      {
                        title: 'Created',
                        dataIndex: 'created_at',
                        width: 200,
                        render: (v: string | null) => (
                          <span className="space-tabular">{v ? formatDate(v) : '-'}</span>
                        ),
                      },
                    ])}
                  />
                  <div
                    style={{
                      display: 'flex',
                      alignItems: 'center',
                      justifyContent: 'space-between',
                      gap: 12,
                      padding: '10px 16px',
                      borderTop: '1px solid var(--border-soft)',
                      flexWrap: 'wrap',
                    }}
                  >
                    <Text type="secondary" className="space-tabular" style={{ fontSize: 'var(--type-compact)' }}>
                      Page {pageNum}
                      {sandboxes ? ` · ${sandboxes.length} ${sandboxes.length === 1 ? 'sandbox' : 'sandboxes'} shown` : ''}
                    </Text>
                    <Space size={8}>
                      <Button
                        size="small"
                        icon={<IconChevronLeft size={14} stroke={1.75} />}
                        disabled={sandboxesLoading || !prevPos}
                        onClick={() => prevPos && loadSandboxesPage(prevPos)}
                      >
                        Previous
                      </Button>
                      <Button
                        size="small"
                        icon={<IconChevronRight size={14} stroke={1.75} />}
                        iconPlacement="end"
                        disabled={sandboxesLoading || !nextPos}
                        onClick={() => nextPos && loadSandboxesPage(nextPos)}
                      >
                        Next
                      </Button>
                    </Space>
                  </div>
                </SectionPanel>
              );
            })(),
          },
          {
            key: 'settings',
            label: 'Branding & Encryption',
            children: (
              <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 340px), 1fr))', gap: 16 }}>
                <SectionPanel
                  title="Branding"
                  subtitle="Configure accent color, secondary surface tint, and organization logo"
                >
                  {brandingError ? (
                    <Alert
                      type="error"
                      showIcon
                      closable={{ onClose: () => setBrandingError(null) }}
                      title={`Branding not saved: ${brandingError}`}
                      style={{ marginBottom: 14 }}
                    />
                  ) : null}
                  <Form form={form} layout="vertical" onFinish={handleSave}>
                    <Form.Item label="Primary Color" htmlFor="theme_primary">
                      <Space.Compact block>
                        <Space.Addon>
                          <input
                            type="color"
                            value={previewPrimary}
                            onChange={(e) => form.setFieldsValue({ theme_primary: e.target.value })}
                            style={{ width: 28, height: 28, border: 'none', padding: 0, cursor: 'pointer' }}
                            aria-label="Primary color picker"
                          />
                        </Space.Addon>
                        <Form.Item name="theme_primary" noStyle>
                          <Input id="theme_primary" aria-label="Primary color hex code" placeholder={defaultPrimaryColor} className="space-mono" />
                        </Form.Item>
                      </Space.Compact>
                    </Form.Item>
                    <Form.Item label="Secondary Color" htmlFor="theme_secondary">
                      <Space.Compact block>
                        <Space.Addon>
                          <input
                            type="color"
                            value={previewSecondary}
                            onChange={(e) => form.setFieldsValue({ theme_secondary: e.target.value })}
                            style={{ width: 28, height: 28, border: 'none', padding: 0, cursor: 'pointer' }}
                            aria-label="Secondary color picker"
                          />
                        </Space.Addon>
                        <Form.Item name="theme_secondary" noStyle>
                          <Input id="theme_secondary" aria-label="Secondary color hex code" placeholder="#F0F0F0" className="space-mono" />
                        </Form.Item>
                      </Space.Compact>
                    </Form.Item>
                    <Form.Item label="Logo URL" name="logo_url">
                      <Input placeholder="https://example.com/logo.png" />
                    </Form.Item>
                    <Form.Item style={{ marginBottom: 0 }}>
                      <Button
                        type="primary"
                        htmlType="submit"
                        icon={<IconDeviceFloppy size={15} stroke={1.75} />}
                        loading={saving}
                      >
                        Save Branding
                      </Button>
                    </Form.Item>
                  </Form>

                  <div
                    style={{
                      marginTop: 16,
                      padding: 12,
                      borderRadius: 'var(--radius-md)',
                      border: '1px solid var(--border-soft)',
                      backgroundColor: 'var(--bg-subtle)',
                    }}
                  >
                    <div style={{ fontSize: 'var(--type-caption)', color: 'var(--fg-secondary)', marginBottom: 8 }}>Live preview</div>
                    <Space size={12} align="center" wrap>
                      <span
                        style={{
                          display: 'inline-block',
                          width: 24,
                          height: 24,
                          borderRadius: 'var(--radius-sm)',
                          backgroundColor: previewPrimary,
                          border: '1px solid var(--border-base)',
                        }}
                        title={`Primary: ${previewPrimary}`}
                      />
                      <span
                        style={{
                          display: 'inline-block',
                          width: 24,
                          height: 24,
                          borderRadius: 'var(--radius-sm)',
                          backgroundColor: previewSecondary,
                          border: '1px solid var(--border-base)',
                        }}
                        title={`Secondary: ${previewSecondary}`}
                      />
                      {previewLogo ? (
                        <img
                          src={previewLogo}
                          alt="Organization logo preview"
                          style={{ maxHeight: 32, maxWidth: 160, objectFit: 'contain' }}
                        />
                      ) : (
                        <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>
                          No logo configured
                        </Text>
                      )}
                    </Space>
                  </div>
                </SectionPanel>

                <SectionPanel
                  title="BYOK Encryption"
                  subtitle="Bring-your-own-key volume and credential encryption"
                  extra={
                    <StatusPill
                      tone={org.byok_enabled ? 'info' : 'neutral'}
                      icon={<IconLock size={12} stroke={1.75} />}
                    >
                      {org.byok_enabled ? 'Enabled' : 'Disabled'}
                    </StatusPill>
                  }
                >
                  <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
                    <div style={{ display: 'flex', alignItems: 'center', gap: 12 }}>
                      <Switch
                        checked={org.byok_enabled}
                        loading={byokSaving}
                        onChange={confirmByokToggle}
                        aria-label="Toggle BYOK encryption"
                      />
                      <Text style={{ fontWeight: 500 }}>
                        Encrypt this organization&apos;s sandboxes with its own key
                      </Text>
                    </div>

                    <Text type="secondary" style={{ fontSize: 'var(--type-compact)', lineHeight: 1.5 }}>
                      Applies to new non-fork sandboxes and credentials when cluster BYOK is enabled. Existing sandboxes keep their original encryption state.
                    </Text>

                    <div>
                      <Button
                        type="text"
                        size="small"
                        icon={
                          byokDetailsOpen ? (
                            <IconChevronUp size={14} stroke={1.75} />
                          ) : (
                            <IconChevronDown size={14} stroke={1.75} />
                          )
                        }
                        onClick={() => setByokDetailsOpen((v) => !v)}
                        aria-expanded={byokDetailsOpen}
                        style={{ paddingLeft: 0 }}
                      >
                        {byokDetailsOpen ? 'Hide technical details' : 'Show technical details'}
                      </Button>
                      {byokDetailsOpen ? (
                        <div
                          style={{
                            marginTop: 8,
                            padding: 12,
                            borderRadius: 'var(--radius-md)',
                            border: '1px solid var(--border-soft)',
                            backgroundColor: 'var(--bg-subtle)',
                            fontSize: 'var(--type-compact)',
                            overflowWrap: 'anywhere',
                            lineHeight: 1.55,
                            color: 'var(--fg-secondary)',
                          }}
                        >
                          {BYOK_CARD_TEXT}
                        </div>
                      ) : null}
                    </div>

                    <div
                      style={{
                        paddingTop: 12,
                        borderTop: '1px solid var(--border-soft)',
                      }}
                    >
                      {masterKey ? (
                        <Descriptions size="small" column={1}>
                          <Descriptions.Item label="Key status">
                            <StatusPill tone="positive">Provisioned</StatusPill>
                          </Descriptions.Item>
                          <Descriptions.Item label="Provider">
                            <code className="space-mono">{masterKey.provider}</code>
                          </Descriptions.Item>
                          <Descriptions.Item label="Provisioned at">
                            <span className="space-tabular">{masterKey.created_at}</span>
                          </Descriptions.Item>
                        </Descriptions>
                      ) : (
                        <Text type="secondary" style={{ fontSize: 'var(--type-compact)' }}>
                          No branching key has been provisioned yet. The Credentials Authority provisions one on first encrypted use.
                        </Text>
                      )}
                    </div>
                  </div>
                </SectionPanel>
              </div>
            ),
          },
        ]}
      />
    </div>
  );
}

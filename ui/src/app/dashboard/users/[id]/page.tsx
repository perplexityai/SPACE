import { useEffect, useRef, useState } from 'react';
import { Link, useLocation, useParams } from 'wouter';
import {
  Alert,
  App,
  Button,
  Descriptions,
  Form,
  Input,
  Modal,
  Popconfirm,
  Select,
  Space,
  Table,
  Tooltip,
  Typography,
} from 'antd';
import { IconEdit, IconKey, IconRefresh, IconTrash } from '@tabler/icons-react';

import LoadFailureResult from '@/components/load-failure-result';
import { EmailText, PageHeader, SectionPanel, StatusPill, stackColumns, type SemanticTone } from '@/components/ui-primitives';
import { adminApi } from '@/lib/api';
import { useAuth } from '@/lib/auth';
import { loadFailureFrom, type LoadFailure } from '@/lib/load-failure';
import { publicSandboxIdFromAny } from '@/lib/sandbox-id';
import { setSignInNotice } from '@/lib/sign-in-notice';
import { AdminUser, ApiKeyMetadata, Organization, Sandbox, UserRole } from '@/lib/types';
import {
  MAX_PASSWORD_BYTES,
  USER_DELETE_CONSEQUENCES,
  USER_OWNS_SANDBOXES,
  passwordTooLong,
  userDeleteFailureMessage,
} from '@/lib/user-delete';
import { passwordChangeOutcome } from '@/lib/user-password';
import {
  assignableRoleOptions,
  canDeleteUser,
  canManageUserRole,
  roleChangeConfirmation,
  roleLabels,
} from '@/lib/userRoles';

const { Text } = Typography;

type EditValues = { display_name: string; email: string };
type PasswordValues = { password: string; confirm: string };

const ORG_SANDBOX_LIMIT = 5000;
const LOOSE_EMAIL = /^[^@\s]+@[^@\s]+$/;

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

export default function UserDetailPage() {
  const { message, modal } = App.useApp();
  const [, setLocation] = useLocation();
  const { id } = useParams<{ id: string }>();
  const { user: currentUser, cluster, authMode } = useAuth();
  const [user, setUser] = useState<AdminUser | null>(null);
  const [org, setOrg] = useState<Organization | null>(null);
  const [visibleOrgIds, setVisibleOrgIds] = useState<string[]>([]);
  const [updatingRole, setUpdatingRole] = useState(false);
  const [loadError, setLoadError] = useState<LoadFailure | null>(null);
  const [attempt, setAttempt] = useState(0);
  const [sandboxes, setSandboxes] = useState<Sandbox[] | null>(null);
  const [sandboxesError, setSandboxesError] = useState<string | null>(null);
  const [keys, setKeys] = useState<ApiKeyMetadata[] | null>(null);
  const [keysError, setKeysError] = useState<string | null>(null);
  const [editOpen, setEditOpen] = useState(false);
  const [passwordOpen, setPasswordOpen] = useState(false);
  const [saving, setSaving] = useState(false);
  const userRequest = useRef(0);
  const [reloadError, setReloadError] = useState<string | null>(null);
  const [passwordForm] = Form.useForm<PasswordValues>();

  const errorText = (err: unknown, fallback: string) => (err instanceof Error && err.message ? err.message : fallback);

  const reloadUser = async (saved?: AdminUser) => {
    const request = ++userRequest.current;
    try {
      const fresh = await adminApi.get<AdminUser>(`/v1/users/${id}`);
      if (request !== userRequest.current) return;
      setUser(fresh);
      setReloadError(null);
    } catch (err: unknown) {
      if (request !== userRequest.current) return;
      if (saved) setUser(saved);
      setReloadError(errorText(err, 'Failed to load user'));
    }
  };

  const loadSandboxes = (u: AdminUser) => {
    setSandboxes(null);
    setSandboxesError(null);
    adminApi
      .get<Sandbox[]>(`/v1/sandboxes?org_id=${u.org_id}&limit=${ORG_SANDBOX_LIMIT}`)
      .then((rows) => setSandboxes(rows.filter((sandbox) => sandbox.user_id === u.id)))
      .catch((err: unknown) => setSandboxesError(errorText(err, 'Failed to load sandboxes')));
  };

  const loadKeys = (u: AdminUser) => {
    setKeys(null);
    setKeysError(null);
    adminApi
      .get<ApiKeyMetadata[]>(`/v1/orgs/${u.org_id}/api-keys`)
      .then((rows) => setKeys(rows.filter((key) => key.created_by === u.id)))
      .catch((err: unknown) => setKeysError(errorText(err, 'Failed to load API keys')));
  };

  useEffect(() => {
    setLoadError(null);
    adminApi
      .get<AdminUser>(`/v1/users/${id}`)
      .then((u) => {
        setUser(u);
        adminApi.get<Organization>(`/v1/orgs/${u.org_id}`).then(setOrg).catch(() => {});
        loadSandboxes(u);
        loadKeys(u);
      })
      .catch((err: unknown) => setLoadError(loadFailureFrom(err, 'Failed to load user')));
    adminApi
      .get<Organization[]>('/v1/orgs')
      .then((orgs) => setVisibleOrgIds(orgs.map((o) => o.id)))
      .catch(() => setVisibleOrgIds([]));
  }, [id, attempt]);

  if (loadError) {
    return (
      <LoadFailureResult
        failure={loadError}
        noun="user"
        id={id}
        backHref="/dashboard/users"
        backLabel="Users"
        onRetry={() => setAttempt((value) => value + 1)}
      />
    );
  }

  if (!user) return null;

  const roleOptions = assignableRoleOptions(currentUser, cluster);
  const isSelf = currentUser?.id === user.id;
  const canUpdateRole = !isSelf && canManageUserRole(currentUser, user, cluster, visibleOrgIds) && roleOptions.length > 0;
  const canEdit = isSelf || canManageUserRole(currentUser, user, cluster, visibleOrgIds);
  const canDelete = !isSelf && canDeleteUser(currentUser, user, cluster, visibleOrgIds);
  const canSetPassword = canEdit;
  const passwordChange = passwordChangeOutcome(authMode, isSelf);
  const inManagingOrg = cluster ? user.org_id === cluster.managing_org_id : null;
  const emailLocked = isSelf && authMode?.mode === 'external';

  const applyRole = async (role: UserRole) => {
    setUpdatingRole(true);
    try {
      const saved = await adminApi.put<AdminUser>(`/v1/users/${user.id}/role`, { role });
      message.success('Role updated');
      await reloadUser(saved);
    } catch (err: unknown) {
      message.error(err instanceof Error ? err.message : 'Failed to update role');
    } finally {
      setUpdatingRole(false);
    }
  };

  const handleRoleChange = (role: UserRole) => {
    if (user.role === role) return;
    modal.confirm({
      ...roleChangeConfirmation(user.email, role, { inManagingOrg, currentRole: user.role }),
      onOk: () => applyRole(role),
    });
  };

  const patchUser = async (
    body: Partial<{ email: string; display_name: string; password: string }>,
    done: string,
  ) => {
    setSaving(true);
    try {
      const saved = await adminApi.patch<AdminUser>(`/v1/users/${user.id}`, body);
      if (body.password !== undefined && passwordChange.endsConsoleSession) {
        setSignInNotice('Your password was changed and your sessions ended. Sign in with the new password.');
        localStorage.removeItem('token');
        window.location.assign('/login');
        return true;
      }
      message.success(done);
      await reloadUser(saved);
      return true;
    } catch (err: unknown) {
      message.error(err instanceof Error ? err.message : 'Failed to update user');
      return false;
    } finally {
      setSaving(false);
    }
  };

  const handleDelete = async () => {
    try {
      await adminApi.delete(`/v1/users/${user.id}`);
      message.success('User deleted');
      setLocation('/dashboard/users');
    } catch (err: unknown) {
      message.error(userDeleteFailureMessage(err));
    }
  };

  const ownsSandboxes = (sandboxes?.length ?? 0) > 0;

  return (
    <div>
      <PageHeader
        backHref="/dashboard/users"
        backLabel="Users"
        title={user.display_name}
        subtitle={<EmailText value={user.email} />}
        meta={
          <Space size={8} wrap>
            <StatusPill tone={user.role === 'organization_admin' ? 'info' : 'neutral'}>
              {roleLabels[user.role]}
            </StatusPill>
            <StatusPill tone={user.password_login_configured ? 'positive' : 'neutral'}>
              {user.password_login_configured ? 'Password login configured' : 'No password login'}
            </StatusPill>
          </Space>
        }
        actions={
          canEdit ? (
            <>
              <Button icon={<IconEdit size={15} stroke={1.75} />} onClick={() => setEditOpen(true)}>
                Edit
              </Button>
              {canSetPassword ? (
                <Button
                  icon={<IconKey size={15} stroke={1.75} />}
                  onClick={() => {
                    passwordForm.resetFields();
                    setPasswordOpen(true);
                  }}
                >
                  Set password
                </Button>
              ) : null}
              {canDelete && sandboxesError ? (
                <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>
                  Sandbox list unavailable
                </Text>
              ) : null}
              {canDelete ? (
                ownsSandboxes ? (
                  <Tooltip title={USER_OWNS_SANDBOXES}>
                    <Button danger icon={<IconTrash size={15} stroke={1.75} />} disabled>
                      Delete
                    </Button>
                  </Tooltip>
                ) : (
                  <Popconfirm
                    title="Delete this user?"
                    description={USER_DELETE_CONSEQUENCES}
                    okText="Delete"
                    okButtonProps={{ danger: true }}
                    onConfirm={handleDelete}
                  >
                    <Button danger icon={<IconTrash size={15} stroke={1.75} />}>
                      Delete
                    </Button>
                  </Popconfirm>
                )
              ) : null}
            </>
          ) : undefined
        }
      />

      {reloadError ? (
        <Alert
          type="warning"
          showIcon
          style={{ marginBottom: 16 }}
          title={`Saved; the page could not reload the user: ${reloadError}`}
          action={
            <Button size="small" icon={<IconRefresh size={14} stroke={1.75} />} onClick={() => void reloadUser()}>
              Retry
            </Button>
          }
        />
      ) : null}

      <div
        style={{
          display: 'flex',
          flexWrap: 'wrap',
          gap: 16,
          alignItems: 'start',
        }}
      >
        <SectionPanel
          title="Account details"
          subtitle="Identity, organization membership, and role"
          style={{ flex: '1 1 360px', minWidth: 0 }}
        >
          <Descriptions className="space-account-details" size="small" column={1}>
            <Descriptions.Item label="Email"><EmailText value={user.email} /></Descriptions.Item>
            <Descriptions.Item label="Role">
              {canUpdateRole ? (
                <Select<UserRole>
                  aria-label="Account role"
                  value={user.role}
                  options={roleOptions}
                  loading={updatingRole}
                  disabled={updatingRole}
                  style={{ width: '100%', maxWidth: 300 }}
                  onChange={handleRoleChange}
                />
              ) : (
                <StatusPill tone={user.role === 'organization_admin' ? 'info' : 'neutral'}>
                  {roleLabels[user.role]}
                </StatusPill>
              )}
            </Descriptions.Item>
            <Descriptions.Item label="Organization">
              <Link href={`/dashboard/orgs/${user.org_id}`} style={{ overflowWrap: 'anywhere' }}>{org?.name ?? user.org_id}</Link>
            </Descriptions.Item>
            <Descriptions.Item label="Password login">
              <StatusPill tone={user.password_login_configured ? 'positive' : 'neutral'}>
                {user.password_login_configured ? 'Configured' : 'Not configured'}
              </StatusPill>
            </Descriptions.Item>
            <Descriptions.Item label="User ID">
              <Text className="space-mono" code copyable style={{ fontSize: 'var(--type-caption)' }}>
                {user.id}
              </Text>
            </Descriptions.Item>
          </Descriptions>
        </SectionPanel>

        <div style={{ display: 'flex', flexDirection: 'column', flex: '2 1 580px', gap: 16, minWidth: 0 }}>
          <SectionPanel
            title={`Owned sandboxes (${sandboxes ? sandboxes.length : sandboxesError ? 'error' : '...'})`}
            extra={<Link href={`/dashboard/sandboxes?org=${user.org_id}`}>Organization sandboxes</Link>}
            noPadding
          >
            {sandboxesError ? (
              <div style={{ padding: '12px 16px 0' }}>
                <Alert
                  type="error"
                  showIcon
                  title={`Could not load sandboxes: ${sandboxesError}`}
                  action={
                    <Button
                      size="small"
                      icon={<IconRefresh size={14} stroke={1.75} />}
                      onClick={() => loadSandboxes(user)}
                    >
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
              loading={sandboxes === null && !sandboxesError}
              pagination={false}
              scroll={{ x: 560 }}
              locale={{
                emptyText: sandboxesError
                  ? 'Not loaded'
                  : `No sandboxes owned by this user among the organization's newest ${ORG_SANDBOX_LIMIT}`,
              }}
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
                  width: 120,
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
                  width: 175,
                  render: (v: string | null) => (
                    <span className="space-tabular">{v ? new Date(v).toLocaleString() : '-'}</span>
                  ),
                },
              ])}
            />
          </SectionPanel>

          <SectionPanel
            title={`API keys created by this user (${keys ? keys.length : keysError ? 'error' : '...'})`}
            noPadding
          >
            {keysError ? (
              <div style={{ padding: '12px 16px 0' }}>
                <Alert
                  type="error"
                  showIcon
                  title={`Could not load API keys: ${keysError}`}
                  action={
                    <Button
                      size="small"
                      icon={<IconRefresh size={14} stroke={1.75} />}
                      onClick={() => loadKeys(user)}
                    >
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
              dataSource={keys ?? []}
              loading={keys === null && !keysError}
              pagination={false}
              scroll={{ x: 500 }}
              locale={{ emptyText: keysError ? 'Not loaded' : 'None' }}
              columns={stackColumns<ApiKeyMetadata>([
                { title: 'Name', dataIndex: 'name' },
                {
                  title: 'Key ID',
                  dataIndex: 'id',
                  render: (v: string) => (
                    <Text className="space-mono" code copyable>
                      {v}
                    </Text>
                  ),
                },
                {
                  title: 'Created',
                  dataIndex: 'created_at',
                  width: 185,
                  render: (v: string) => <span className="space-tabular">{new Date(v).toLocaleString()}</span>,
                },
              ])}
            />
          </SectionPanel>
        </div>
      </div>

      {editOpen ? (
        <EditUserDialog
          user={user}
          emailLocked={emailLocked}
          saving={saving}
          onCancel={() => setEditOpen(false)}
          onSave={async (values) => {
            const body = emailLocked
              ? { display_name: values.display_name }
              : { display_name: values.display_name, email: values.email };
            if (await patchUser(body, 'User updated')) setEditOpen(false);
          }}
        />
      ) : null}

      <Modal
        title="Set password"
        open={passwordOpen}
        okText="Set password"
        confirmLoading={saving}
        onOk={() => passwordForm.submit()}
        onCancel={() => setPasswordOpen(false)}
        destroyOnHidden
      >
        <Typography.Paragraph><EmailText value={user.email} /></Typography.Paragraph>
        <Typography.Paragraph type="secondary">{passwordChange.notice}</Typography.Paragraph>
        <Form
          form={passwordForm}
          layout="vertical"
          preserve={false}
          onFinish={async (values) => {
            if (await patchUser({ password: values.password }, 'Password set')) setPasswordOpen(false);
          }}
        >
          <Form.Item
            name="password"
            label="New password"
            rules={[
              { required: true },
              {
                validator: (_, value: string | undefined) =>
                  value && passwordTooLong(value)
                    ? Promise.reject(new Error(`At most ${MAX_PASSWORD_BYTES} bytes`))
                    : Promise.resolve(),
              },
            ]}
          >
            <Input.Password autoComplete="new-password" />
          </Form.Item>
          <Form.Item
            name="confirm"
            label="Repeat password"
            dependencies={['password']}
            rules={[
              { required: true },
              ({ getFieldValue }) => ({
                validator: (_, value) =>
                  !value || value === getFieldValue('password')
                    ? Promise.resolve()
                    : Promise.reject(new Error('Passwords differ')),
              }),
            ]}
          >
            <Input.Password autoComplete="new-password" />
          </Form.Item>
        </Form>
      </Modal>
    </div>
  );
}

function EditUserDialog({
  user,
  emailLocked,
  saving,
  onCancel,
  onSave,
}: {
  user: AdminUser;
  emailLocked: boolean;
  saving: boolean;
  onCancel: () => void;
  onSave: (values: EditValues) => Promise<void>;
}) {
  const [form] = Form.useForm<EditValues>();
  return (
    <Modal title="Edit user" open okText="Save" confirmLoading={saving} onOk={() => form.submit()} onCancel={onCancel}>
      <Form
        form={form}
        layout="vertical"
        initialValues={{ display_name: user.display_name, email: user.email }}
        onFinish={onSave}
      >
        <Form.Item name="display_name" label="Display name" rules={[{ required: true }]}>
          <Input autoComplete="off" />
        </Form.Item>
        <Form.Item
          name="email"
          label="Email"
          rules={emailLocked ? [] : [{ required: true }, { pattern: LOOSE_EMAIL, message: 'Enter an email address' }]}
          extra={
            emailLocked
              ? 'Your email is how external sign-in identifies you. Changing it here would lock you out, so it cannot be edited from your own page.'
              : undefined
          }
        >
          <Input autoComplete="off" disabled={emailLocked} />
        </Form.Item>
      </Form>
    </Modal>
  );
}

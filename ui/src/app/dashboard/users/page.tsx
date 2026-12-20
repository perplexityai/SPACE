import { useEffect, useId, useMemo, useRef, useState } from 'react';
import { Link } from 'wouter';
import { App, Button, Form, Input, Modal, Popconfirm, Select, Table, Tooltip, Typography } from 'antd';
import { IconPlus, IconRefresh, IconSearch, IconTrash } from '@tabler/icons-react';
import type { ColumnsType } from 'antd/es/table';

import { ResponsiveRecords } from '@/components/responsive-records';
import { EmailText, PageHeader, SectionPanel, StatusPill } from '@/components/ui-primitives';
import { adminApi } from '@/lib/api';
import { useAuth } from '@/lib/auth';
import { AdminUser, Organization, UserRole } from '@/lib/types';
import { USER_DELETE_CONSEQUENCES, userDeleteFailureMessage } from '@/lib/user-delete';
import { passwordChangeOutcome } from '@/lib/user-password';
import {
  assignableRoleOptions,
  canDeleteUser,
  canManageUserRole,
  roleChangeConfirmation,
  roleLabels,
} from '@/lib/userRoles';

export default function UsersPage({ embedded = false }: { embedded?: boolean }) {
  const { message, modal } = App.useApp();
  const { user: currentUser, org: currentOrg, cluster, authMode } = useAuth();
  const createPasswordHint = passwordChangeOutcome(authMode, false).createHint;
  const [orgs, setOrgs] = useState<Organization[]>([]);
  const [selectedOrgId, setSelectedOrgId] = useState('');
  const [users, setUsers] = useState<AdminUser[]>([]);
  const [loading, setLoading] = useState(false);
  const [query, setQuery] = useState('');
  const [updatingRoleId, setUpdatingRoleId] = useState<string | null>(null);
  const [createOpen, setCreateOpen] = useState(false);
  const [creating, setCreating] = useState(false);
  const [form] = Form.useForm();
  const createFormId = useId();
  const createRoleOptions = assignableRoleOptions(currentUser, cluster);
  const visibleOrgIds = orgs.map((org) => org.id);

  const selectedOrgRef = useRef(selectedOrgId);
  selectedOrgRef.current = selectedOrgId;
  const usersLoadRequest = useRef(0);
  const usersLoadAbortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    adminApi
      .get<Organization[]>('/v1/orgs', { signal: controller.signal })
      .then((loaded) => {
        if (controller.signal.aborted) return;
        setOrgs(loaded);
        if (loaded.length > 0 && !selectedOrgRef.current) {
          setSelectedOrgId((loaded.find((org) => org.id === currentOrg?.id) ?? loaded[0]).id);
        }
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted) return;
        message.error(err instanceof Error ? err.message : 'Failed to load organizations');
      });
    return () => controller.abort();
  }, []);

  const loadUsers = (orgId: string) => {
    if (!orgId) return;
    const requestId = ++usersLoadRequest.current;
    usersLoadAbortRef.current?.abort();
    const controller = new AbortController();
    usersLoadAbortRef.current = controller;
    setLoading(true);
    adminApi
      .get<AdminUser[]>(`/v1/orgs/${orgId}/users`, { signal: controller.signal })
      .then((loaded) => {
        if (controller.signal.aborted || requestId !== usersLoadRequest.current || selectedOrgRef.current !== orgId) return;
        setUsers(loaded);
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted || requestId !== usersLoadRequest.current || selectedOrgRef.current !== orgId) return;
        setUsers([]);
        message.error(err instanceof Error ? err.message : 'Failed to load users');
      })
      .finally(() => {
        if (usersLoadAbortRef.current === controller) usersLoadAbortRef.current = null;
        if (!controller.signal.aborted && requestId === usersLoadRequest.current) setLoading(false);
      });
  };

  useEffect(() => {
    if (selectedOrgId) {
      loadUsers(selectedOrgId);
    }
    return () => {
      usersLoadRequest.current += 1;
      usersLoadAbortRef.current?.abort();
      usersLoadAbortRef.current = null;
    };
  }, [selectedOrgId]);

  const openCreate = () => {
    form.resetFields();
    form.setFieldsValue({ role: 'member' });
    setCreateOpen(true);
  };

  const handleCreate = async (values: { email: string; password: string; display_name: string; role: UserRole }) => {
    const targetOrgId = selectedOrgId;
    if (!targetOrgId) return;
    setCreating(true);
    try {
      await adminApi.post(`/v1/orgs/${targetOrgId}/users`, values);
      setCreateOpen(false);
      form.resetFields();
      if (selectedOrgRef.current === targetOrgId) {
        const requestId = ++usersLoadRequest.current;
        usersLoadAbortRef.current?.abort();
        const controller = new AbortController();
        usersLoadAbortRef.current = controller;
        try {
          const updated = await adminApi.get<AdminUser[]>(`/v1/orgs/${targetOrgId}/users`, {
            signal: controller.signal,
          });
          if (!controller.signal.aborted && requestId === usersLoadRequest.current && selectedOrgRef.current === targetOrgId) {
            setUsers(updated);
          }
        } finally {
          if (usersLoadAbortRef.current === controller) usersLoadAbortRef.current = null;
          if (!controller.signal.aborted && requestId === usersLoadRequest.current) setLoading(false);
        }
      }
      message.success('User created');
    } catch (err: unknown) {
      message.error(err instanceof Error ? err.message : 'Failed to create user');
    } finally {
      setCreating(false);
    }
  };

  const handleRoleChange = (target: AdminUser, role: UserRole) => {
    if (target.role === role) return;
    modal.confirm({
      ...roleChangeConfirmation(target.email, role, {
        inManagingOrg: cluster ? target.org_id === cluster.managing_org_id : null,
        currentRole: target.role,
      }),
      onOk: () => applyRole(target, role),
    });
  };

  const applyRole = async (target: AdminUser, role: UserRole) => {
    setUpdatingRoleId(target.id);
    try {
      const updated = await adminApi.put<AdminUser>(`/v1/users/${target.id}/role`, { role });
      usersLoadRequest.current += 1;
      usersLoadAbortRef.current?.abort();
      usersLoadAbortRef.current = null;
      setLoading(false);
      setUsers((current) => current.map((user) => (user.id === updated.id ? updated : user)));
      message.success('Role updated');
    } catch (err: unknown) {
      message.error(err instanceof Error ? err.message : 'Failed to update role');
    } finally {
      setUpdatingRoleId(null);
    }
  };

  const handleDelete = async (id: string) => {
    try {
      await adminApi.delete(`/v1/users/${id}`);
      usersLoadRequest.current += 1;
      usersLoadAbortRef.current?.abort();
      usersLoadAbortRef.current = null;
      setLoading(false);
      setUsers((current) => current.filter((u) => u.id !== id));
      message.success('User deleted');
    } catch (err: unknown) {
      message.error(userDeleteFailureMessage(err));
    }
  };

  const filteredUsers = useMemo(() => {
    const needle = query.trim().toLowerCase();
    if (!needle) return users;
    return users.filter((u) =>
      [u.email, u.display_name, roleLabels[u.role]].some((v) => v?.toLowerCase().includes(needle)),
    );
  }, [users, query]);

  const renderUserRole = (record: AdminUser, mobile = false) => {
    const options = assignableRoleOptions(currentUser, cluster);
    if (!canManageUserRole(currentUser, record, cluster, visibleOrgIds) || options.length === 0) {
      return (
        <StatusPill tone={record.role === 'organization_admin' ? 'info' : 'neutral'}>
          {roleLabels[record.role] || record.role}
        </StatusPill>
      );
    }

    return (
      <Select<UserRole>
        aria-label={`Role for ${record.email}`}
        size={mobile ? 'middle' : 'small'}
        value={record.role}
        options={options}
        loading={updatingRoleId === record.id}
        disabled={updatingRoleId !== null}
        style={{ width: 180, maxWidth: '100%', flex: mobile ? '1 1 180px' : undefined }}
        onChange={(nextRole) => handleRoleChange(record, nextRole)}
      />
    );
  };

  const renderUserDelete = (record: AdminUser) => {
    const canDelete = canDeleteUser(currentUser, record, cluster, visibleOrgIds);
    return (
      <Popconfirm
        title="Delete this user?"
        description={USER_DELETE_CONSEQUENCES}
        okText="Delete"
        okButtonProps={{ danger: true }}
        onConfirm={() => handleDelete(record.id)}
        disabled={!canDelete}
      >
        <Button
          type="text"
          danger
          icon={<IconTrash size={15} stroke={1.75} />}
          size="small"
          disabled={!canDelete}
          aria-label={`Delete ${record.email}`}
        />
      </Popconfirm>
    );
  };

  const columns: ColumnsType<AdminUser> = [
    {
      title: 'Email',
      dataIndex: 'email',
      render: (email: string, record: AdminUser) => (
        <Link href={`/dashboard/users/${record.id}`} style={{ overflowWrap: 'anywhere', wordBreak: 'break-word' }}>
          {email}
        </Link>
      ),
    },
    {
      title: 'Name',
      dataIndex: 'display_name',
      render: (name: string, record: AdminUser) => (
        <Link href={`/dashboard/users/${record.id}`}>{name}</Link>
      ),
    },
    {
      title: 'Role',
      dataIndex: 'role',
      width: 195,
      render: (_: UserRole, record: AdminUser) => renderUserRole(record),
    },
    {
      title: 'Password login',
      dataIndex: 'password_login_configured',
      width: 150,
      render: (configured: boolean) => (
        <StatusPill tone={configured ? 'positive' : 'neutral'}>
          {configured ? 'Configured' : 'Not configured'}
        </StatusPill>
      ),
    },
    {
      title: 'Actions',
      width: 90,
      align: 'right',
      render: (_, record) => renderUserDelete(record),
    },
  ];

  const selectedOrgName = orgs.find((o) => o.id === selectedOrgId)?.name ?? 'this organization';

  const createButton = (
    <Button
      type="primary"
      icon={<IconPlus size={16} stroke={1.75} />}
      onClick={openCreate}
      disabled={!selectedOrgId}
    >
      Create user
    </Button>
  );

  const refreshButton = (
    <Tooltip title="Refresh users">
      <Button
        shape="circle"
        icon={<IconRefresh size={16} stroke={1.75} />}
        onClick={() => loadUsers(selectedOrgId)}
        loading={loading}
        disabled={!selectedOrgId}
        aria-label="Refresh users"
      />
    </Tooltip>
  );

  return (
    <div>
      {!embedded ? (
        <PageHeader
          title="Users"
          subtitle="Manage organization accounts, operator roles, and password login status"
          actions={
            <>
              {createButton}
              {refreshButton}
            </>
          }
        />
      ) : null}

      <div className="space-filter-bar" style={{ justifyContent: 'space-between' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap', flex: '1 1 570px', minWidth: 0 }}>
          <Select
            value={selectedOrgId || undefined}
            onChange={setSelectedOrgId}
            placeholder="Select organization"
            style={{ flex: '1 1 300px', minWidth: 0 }}
            aria-label="Organization"
          >
            {orgs.map((o) => (
              <Select.Option key={o.id} value={o.id}>
                {o.name} ({o.slug})
              </Select.Option>
            ))}
          </Select>
          <Input
            allowClear
            prefix={<IconSearch size={15} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} />}
            placeholder="Search by email or name"
            aria-label="Search by email or name"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            style={{ flex: '1 1 260px', minWidth: 0 }}
          />
        </div>
        {embedded ? (
          <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
            {createButton}
            {refreshButton}
          </div>
        ) : null}
      </div>

      <SectionPanel noPadding>
        <ResponsiveRecords
          narrow
          loading={loading && filteredUsers.length === 0}
          cards={() =>
            filteredUsers.length === 0 ? (
              <div className="space-table-empty">{query.trim() ? 'No users match' : 'No users in this organization'}</div>
            ) : (
              filteredUsers.map((record) => (
                <div key={record.id} className="space-mobile-row">
                  <div className="space-mobile-row-head">
                    <Link
                      href={`/dashboard/users/${record.id}`}
                      style={{ minWidth: 0, flex: 1, minHeight: 44, overflowWrap: 'anywhere' }}
                    >
                      <span style={{ fontWeight: 600 }}>{record.display_name || record.email}</span>
                      {record.display_name && record.display_name !== record.email ? (
                        <span style={{ display: 'block', fontSize: 'var(--type-compact)', color: 'var(--fg-secondary)', marginTop: 2 }}>
                          <EmailText value={record.email} />
                        </span>
                      ) : null}
                    </Link>
                    {renderUserDelete(record)}
                  </div>
                  <div className="space-mobile-row-meta" style={{ justifyContent: 'space-between', alignItems: 'center' }}>
                    {renderUserRole(record, true)}
                    <StatusPill tone={record.password_login_configured ? 'positive' : 'neutral'}>
                      {record.password_login_configured ? 'Password login' : 'No password'}
                    </StatusPill>
                  </div>
                </div>
              ))
            )
          }
        >
          <Table
            className="compact-table"
            columns={columns}
            dataSource={filteredUsers}
            rowKey="id"
            loading={loading}
            size="small"
            scroll={{ x: 680 }}
            pagination={false}
            locale={{ emptyText: query.trim() ? 'No users match' : 'No users in this organization' }}
          />
        </ResponsiveRecords>
      </SectionPanel>

      <Modal
        title="Create user"
        open={createOpen}
        onCancel={() => {
          if (!creating) setCreateOpen(false);
        }}
        okText="Create user"
        okButtonProps={{ htmlType: 'submit', form: createFormId }}
        confirmLoading={creating}
        cancelButtonProps={{ disabled: creating }}
        closable={!creating}
        mask={{ closable: !creating }}
        destroyOnHidden
      >
        <Typography.Paragraph type="secondary" style={{ overflowWrap: 'anywhere' }}>
          Organization: {selectedOrgName}
        </Typography.Paragraph>
        <Form
          id={createFormId}
          form={form}
          layout="vertical"
          onFinish={handleCreate}
          initialValues={{ role: 'member' }}
          disabled={creating}
          preserve={false}
        >
          <Form.Item name="email" label="Email" rules={[{ required: true, message: 'Email is required' }]}>
            <Input placeholder="operator@example.com" autoComplete="off" />
          </Form.Item>
          <Form.Item name="display_name" label="Display name" rules={[{ required: true, message: 'Display name is required' }]}>
            <Input placeholder="Full name" autoComplete="off" />
          </Form.Item>
          <Form.Item name="password" label="Password" rules={[{ required: true, message: 'Password is required' }]}>
            <Input.Password placeholder="Password" autoComplete="new-password" />
          </Form.Item>
          <Form.Item name="role" label="Role">
            <Select>
              {createRoleOptions.map((option) => (
                <Select.Option key={option.value} value={option.value}>
                  {option.label}
                </Select.Option>
              ))}
            </Select>
          </Form.Item>
        </Form>
        {createPasswordHint ? (
          <Typography.Paragraph type="secondary" style={{ marginTop: 4, marginBottom: 0, fontSize: 'var(--type-compact)' }}>
            {createPasswordHint}
          </Typography.Paragraph>
        ) : null}
      </Modal>
    </div>
  );
}

import { useEffect, useId, useMemo, useRef, useState } from 'react';
import { Link } from 'wouter';
import { App, Button, Form, Input, Modal, Popconfirm, Select, Space, Spin, Table, Tooltip } from 'antd';
import { IconPlus, IconRefresh, IconSearch, IconServer, IconShieldCheck, IconTrash } from '@tabler/icons-react';
import type { ColumnsType } from 'antd/es/table';

import { PageHeader, SectionPanel, StatusPill } from '@/components/ui-primitives';
import { adminApi } from '@/lib/api';
import { useAuth } from '@/lib/auth';
import { Cluster, Organization } from '@/lib/types';
import { isManagingOrgAdmin } from '@/lib/userRoles';

export default function OrgsPage() {
  const { message } = App.useApp();
  const { user, cluster, refreshCluster } = useAuth();
  const [orgs, setOrgs] = useState<Organization[]>([]);
  const [loading, setLoading] = useState(false);
  const [query, setQuery] = useState('');
  const [createOpen, setCreateOpen] = useState(false);
  const [creating, setCreating] = useState(false);
  const createPending = useRef(false);
  const [updatingManagingOrgId, setUpdatingManagingOrgId] = useState<string | null>(null);
  const [form] = Form.useForm();
  const createFormId = useId();
  const latestLoad = useRef(0);
  const loadAbortRef = useRef<AbortController | null>(null);

  const load = () => {
    const requestId = ++latestLoad.current;
    loadAbortRef.current?.abort();
    const controller = new AbortController();
    loadAbortRef.current = controller;
    setLoading(true);
    adminApi
      .get<Organization[]>('/v1/orgs', { signal: controller.signal })
      .then((data) => {
        if (controller.signal.aborted || requestId !== latestLoad.current) return;
        setOrgs(data);
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted || requestId !== latestLoad.current) return;
        message.error(err instanceof Error ? err.message : 'Failed to load organizations');
      })
      .finally(() => {
        if (loadAbortRef.current === controller) loadAbortRef.current = null;
        if (!controller.signal.aborted && requestId === latestLoad.current) setLoading(false);
      });
  };

  useEffect(() => {
    load();
    return () => {
      latestLoad.current += 1;
      loadAbortRef.current?.abort();
      loadAbortRef.current = null;
    };
  }, []);

  const closeCreate = () => {
    if (createPending.current) return;
    setCreateOpen(false);
    form.resetFields();
  };

  const handleCreate = async (values: { name: string; slug: string; parent_id?: string }) => {
    if (createPending.current) return;
    createPending.current = true;
    setCreating(true);
    try {
      await adminApi.post('/v1/orgs', { ...values, parent_id: values.parent_id || null });
      setCreateOpen(false);
      form.resetFields();
      load();
      message.success('Organization created');
    } catch (err: unknown) {
      message.error(err instanceof Error ? err.message : 'Failed to create organization');
    } finally {
      createPending.current = false;
      setCreating(false);
    }
  };

  const handleDelete = async (id: string) => {
    try {
      await adminApi.delete(`/v1/orgs/${id}`);
      load();
      message.success('Organization deleted');
    } catch (err: unknown) {
      message.error(err instanceof Error ? err.message : 'Failed to delete organization');
    }
  };

  const handleSetManagingOrg = async (id: string) => {
    setUpdatingManagingOrgId(id);
    try {
      const updated = await adminApi.patch<Cluster>('/v1/cluster', { managing_org_id: id });
      refreshCluster(updated);
      message.success('Cluster manager updated');
    } catch (err: unknown) {
      message.error(err instanceof Error ? err.message : 'Failed to update cluster manager');
    } finally {
      setUpdatingManagingOrgId(null);
    }
  };

  const filteredOrgs = useMemo(() => {
    const needle = query.trim().toLowerCase();
    if (!needle) return orgs;
    return orgs.filter((o) =>
      [o.name, o.slug, o.id].some((v) => v.toLowerCase().includes(needle)),
    );
  }, [orgs, query]);

  const managingOrgAdmin = isManagingOrgAdmin(user, cluster);
  const renderOrgActions = (record: Organization) => {
    const isManagingOrg = record.id === cluster?.managing_org_id;
    const canSetManagingOrg = managingOrgAdmin && !isManagingOrg;
    const canDelete = managingOrgAdmin && !isManagingOrg;
    return (
      <Space size={6}>
        <Popconfirm
          title="Make this organization the cluster manager?"
          onConfirm={() => handleSetManagingOrg(record.id)}
          disabled={!canSetManagingOrg}
        >
          <Button
            size="small"
            icon={<IconServer size={14} stroke={1.75} />}
            loading={updatingManagingOrgId === record.id}
            disabled={!canSetManagingOrg || updatingManagingOrgId !== null}
          >
            Make manager
          </Button>
        </Popconfirm>
        <Popconfirm
          title="Delete this organization?"
          onConfirm={() => handleDelete(record.id)}
          disabled={!canDelete}
        >
          <Button
            type="text"
            danger
            icon={<IconTrash size={15} stroke={1.75} />}
            size="small"
            disabled={!canDelete}
            aria-label={`Delete ${record.name}`}
          />
        </Popconfirm>
      </Space>
    );
  };

  const columns: ColumnsType<Organization> = [
    {
      title: 'Name',
      dataIndex: 'name',
      render: (name: string, record) => (
        <Space size={8} wrap>
          <Link href={`/dashboard/orgs/${record.id}`} style={{ fontWeight: 500 }}>
            {name}
          </Link>
          {record.id === cluster?.managing_org_id ? (
            <StatusPill tone="warning" icon={<IconShieldCheck size={12} stroke={1.75} />}>
              Cluster manager
            </StatusPill>
          ) : null}
        </Space>
      ),
    },
    {
      title: 'Slug',
      dataIndex: 'slug',
      render: (slug: string) => <code className="space-mono">{slug}</code>,
    },
    {
      title: 'Parent',
      dataIndex: 'parent_id',
      render: (parentId: string | null) =>
        parentId ? orgs.find((o) => o.id === parentId)?.name || <code className="space-mono">{parentId.slice(0, 8)}</code> : '-',
    },
    {
      title: 'Actions',
      width: 220,
      align: 'right',
      render: (_, record) => renderOrgActions(record),
    },
  ];

  return (
    <div>
      <PageHeader
        title="Organizations"
        subtitle="Manage tenant organizations, parent hierarchy, and cluster management ownership"
        actions={
          <>
            <Tooltip title="Refresh organizations">
              <Button
                shape="circle"
                icon={<IconRefresh size={16} stroke={1.75} />}
                onClick={load}
                loading={loading}
                aria-label="Refresh organizations"
              />
            </Tooltip>
            <Button
              type="primary"
              icon={<IconPlus size={16} stroke={1.75} />}
              disabled={creating}
              onClick={() => {
                form.resetFields();
                setCreateOpen(true);
              }}
            >
              Create organization
            </Button>
          </>
        }
      />

      <div className="space-filter-bar">
        <Input
          allowClear
          prefix={<IconSearch size={15} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} />}
          placeholder="Search organizations by name, slug, or ID"
          value={query}
          onChange={(e) => setQuery(e.target.value)}
          style={{ width: 340, maxWidth: '100%' }}
        />
      </div>

      <SectionPanel noPadding>
        <div className="space-desktop-only">
          <Table
            className="compact-table"
            columns={columns}
            dataSource={filteredOrgs}
            rowKey="id"
            loading={loading}
            size="small"
            scroll={{ x: 640 }}
            pagination={false}
            locale={{ emptyText: query.trim() ? 'No organizations match' : 'No organizations' }}
          />
        </div>
        <div className="space-mobile-only">
          {loading && filteredOrgs.length === 0 ? (
            <div style={{ padding: 28, textAlign: 'center' }}><Spin /></div>
          ) : filteredOrgs.length === 0 ? (
            <div className="space-table-empty">{query.trim() ? 'No organizations match' : 'No organizations'}</div>
          ) : (
            <div className="space-mobile-list">
              {filteredOrgs.map((record) => {
                const isManagingOrg = record.id === cluster?.managing_org_id;
                const parentName = record.parent_id ? orgs.find((o) => o.id === record.parent_id)?.name || record.parent_id.slice(0, 8) : null;
                return (
                  <div key={record.id} className="space-mobile-row">
                    <div className="space-mobile-row-head">
                      <div style={{ minWidth: 0, flex: 1 }}>
                        <Link href={`/dashboard/orgs/${record.id}`} style={{ fontWeight: 600 }}>
                          {record.name}
                        </Link>
                        <div className="space-mono" style={{ fontSize: 12, color: 'var(--fg-secondary)', marginTop: 2 }}>
                          {record.slug}
                        </div>
                      </div>
                      {isManagingOrg ? (
                        <StatusPill tone="warning" icon={<IconShieldCheck size={13} stroke={1.75} />}>
                          Cluster manager
                        </StatusPill>
                      ) : null}
                    </div>
                    {parentName ? (
                      <div className="space-mobile-row-meta">
                        <span>Parent: {parentName}</span>
                      </div>
                    ) : null}
                    {managingOrgAdmin && !isManagingOrg ? (
                      <div style={{ display: 'flex', justifyContent: 'flex-end', paddingTop: 4 }}>
                        {renderOrgActions(record)}
                      </div>
                    ) : null}
                  </div>
                );
              })}
            </div>
          )}
        </div>
      </SectionPanel>

      <Modal
        title="Create organization"
        open={createOpen}
        onCancel={closeCreate}
        okText="Create organization"
        okButtonProps={{ htmlType: 'submit', form: createFormId }}
        confirmLoading={creating}
        cancelButtonProps={{ disabled: creating }}
        closable={!creating}
        mask={{ closable: !creating }}
        keyboard={!creating}
        destroyOnHidden
      >
        <Form
          id={createFormId}
          form={form}
          layout="vertical"
          onFinish={handleCreate}
          disabled={creating}
          preserve={false}
        >
          <Form.Item label="Name" name="name" rules={[{ required: true, message: 'Name required' }]}>
            <Input placeholder="Name" />
          </Form.Item>
          <Form.Item label="Slug" name="slug" rules={[{ required: true, message: 'Slug required' }]}>
            <Input placeholder="Slug" />
          </Form.Item>
          <Form.Item
            label={managingOrgAdmin ? 'Parent (optional)' : 'Parent'}
            name="parent_id"
            rules={managingOrgAdmin ? [] : [{ required: true, message: 'Parent required' }]}
          >
            <Select
              placeholder={managingOrgAdmin ? 'Parent (optional)' : 'Parent'}
              allowClear={managingOrgAdmin}
              style={{ width: '100%' }}
            >
              {orgs.map((o) => (
                <Select.Option key={o.id} value={o.id}>
                  {o.name} ({o.slug})
                </Select.Option>
              ))}
            </Select>
          </Form.Item>
        </Form>
      </Modal>
    </div>
  );
}

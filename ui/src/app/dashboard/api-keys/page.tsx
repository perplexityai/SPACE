import { Suspense, useEffect, useState } from 'react';
import { useSearchParams } from 'wouter';
import {
  Alert,
  App,
  Button,
  Checkbox,
  Form,
  Input,
  Modal,
  Popconfirm,
  Select,
  Space,
  Switch,
  Table,
  Tooltip,
  Typography,
} from 'antd';
import { IconCopy, IconPlus, IconRefresh, IconTrash } from '@tabler/icons-react';
import type { ColumnsType } from 'antd/es/table';

import { ApiKeyCard, apiKeyColumns } from '@/components/api-key-columns';
import { ResponsiveRecords } from '@/components/responsive-records';
import { PageHeader, SectionPanel } from '@/components/ui-primitives';
import { isUnknownFieldRejection } from '@/lib/admin-fallback';
import { adminApi } from '@/lib/api';
import {
  KEY_CROSS_ORG_UNSUPPORTED,
  KEY_USER_CHOICE_UNSUPPORTED,
  canCreateKey,
  createKeyBody,
  crossOrgKeyRefused,
  isCrossOrgKeyRefusal,
  keyActorText,
  keyActsAs,
  keyActsAsText,
  keyActsAsUnknownText,
} from '@/lib/api-keys';
import { useAuth } from '@/lib/auth';
import type {
  AdminUser,
  ApiKeyMetadata,
  ApiSurface,
  CreatedApiKey,
  Organization,
} from '@/lib/types';

const { Paragraph, Text } = Typography;

type CreateApiKeyValues = {
  name: string;
  allowed_surfaces: ApiSurface[];
  user_id?: string | null;
};

export default function ApiKeysPage({ embedded = false }: { embedded?: boolean }) {
  return (
    <Suspense fallback={null}>
      <ApiKeysPageContent embedded={embedded} />
    </Suspense>
  );
}

function ApiKeysPageContent({ embedded }: { embedded: boolean }) {
  // `?org=<id>` opens a given organization's keys (linked from its page).
  const [searchParams] = useSearchParams();
  const requestedOrgId = searchParams.get('org');
  const { message } = App.useApp();
  const { org: signedInOrg, user: signedInUser } = useAuth();
  const [organizations, setOrganizations] = useState<Organization[]>([]);
  const [orgId, setOrgId] = useState<string>();
  const [keys, setKeys] = useState<ApiKeyMetadata[]>([]);
  const [loading, setLoading] = useState(false);
  const [includeRevoked, setIncludeRevoked] = useState(false);
  const [reloadKeys, setReloadKeys] = useState(0);
  const [orgUsers, setOrgUsers] = useState<AdminUser[] | null>(null);
  const [orgUsersError, setOrgUsersError] = useState<string | null>(null);
  const [createOpen, setCreateOpen] = useState(false);
  const [creating, setCreating] = useState(false);
  const [created, setCreated] = useState<{ key: CreatedApiKey; orgName: string; actsAs: string } | null>(null);
  const [crossOrgRefusedFor, setCrossOrgRefusedFor] = useState<string | null>(null);
  useEffect(() => setCrossOrgRefusedFor(null), [orgId]);
  const [reloadUsers, setReloadUsers] = useState(0);
  const [form] = Form.useForm<CreateApiKeyValues>();
  const chosenUserId = Form.useWatch('user_id', form);

  useEffect(() => {
    let active = true;
    adminApi
      .get<Organization[]>('/v1/orgs')
      .then((loaded) => {
        if (!active) return;
        setOrganizations(loaded);
        const preferred =
          loaded.find((candidate) => candidate.id === requestedOrgId) ||
          loaded.find((candidate) => candidate.id === signedInOrg?.id) ||
          loaded[0];
        setOrgId(preferred?.id);
      })
      .catch((error) => {
        if (active) {
          message.error(error instanceof Error ? error.message : 'Failed to load organizations');
        }
      });
    return () => {
      active = false;
    };
  }, [signedInOrg?.id, requestedOrgId]);

  useEffect(() => {
    if (!orgId) {
      setKeys([]);
      setLoading(false);
      return;
    }
    let active = true;
    setKeys([]);
    setLoading(true);
    adminApi
      .get<ApiKeyMetadata[]>(`/v1/orgs/${orgId}/api-keys${includeRevoked ? '?include_revoked=true' : ''}`)
      .then((loadedKeys) => {
        if (active) setKeys(loadedKeys);
      })
      .catch((error) => {
        if (active) {
          setKeys([]);
          message.error(error instanceof Error ? error.message : 'Failed to load API keys');
        }
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => {
      active = false;
    };
  }, [orgId, includeRevoked, reloadKeys]);

  useEffect(() => {
    setOrgUsers(null);
    setOrgUsersError(null);
    if (!orgId) return;
    let active = true;
    adminApi
      .get<AdminUser[]>(`/v1/orgs/${orgId}/users`)
      .then((users) => {
        if (active) setOrgUsers(users);
      })
      .catch((error) => {
        if (active) setOrgUsersError(error instanceof Error ? error.message : 'Failed to load users');
      });
    return () => {
      active = false;
    };
  }, [orgId, reloadUsers]);

  const ownOrg = !!orgId && orgId === signedInOrg?.id;
  const orgName = organizations.find((organization) => organization.id === orgId)?.name ?? 'this organization';
  const actsAs =
    orgId && signedInUser && orgUsers
      ? keyActsAs({ orgId, caller: signedInUser, users: orgUsers, chosenUserId })
      : null;
  const usersLoading = !!orgId && orgUsers === null && orgUsersError === null;
  const crossOrgUnsupported = crossOrgKeyRefused(crossOrgRefusedFor, orgId);
  const createAllowed = canCreateKey({
    usersLoading,
    ownOrg,
    userChosen: actsAs?.kind === 'chosen',
    crossOrgUnsupported,
  });
  const actsAsExtra =
    !ownOrg && crossOrgUnsupported
      ? KEY_CROSS_ORG_UNSUPPORTED
      : actsAs
        ? keyActsAsText(actsAs)
        : keyActsAsUnknownText({ ownOrg, usersError: orgUsersError });

  const openCreate = () => {
    form.resetFields();
    form.setFieldsValue({ allowed_surfaces: ['ecw'] });
    setCreateOpen(true);
  };

  const createKey = async (values: CreateApiKeyValues) => {
    if (!orgId) return;
    setCreating(true);
    try {
      const result = await adminApi.post<CreatedApiKey>(`/v1/orgs/${orgId}/api-keys`, createKeyBody(values));
      setKeys((current) => [result.api_key, ...current]);
      setCreateOpen(false);
      const stored = keyActorText(result.api_key);
      setCreated({
        key: result,
        orgName,
        actsAs: stored.recorded ? stored.text : actsAs && 'user' in actsAs ? actsAs.user.email : stored.text,
      });
      message.success('API key created');
    } catch (error) {
      const userIdRefused = isUnknownFieldRejection(error, 'user_id');
      if (isCrossOrgKeyRefusal(error, ownOrg, userIdRefused)) {
        setCrossOrgRefusedFor(orgId);
        message.error(KEY_CROSS_ORG_UNSUPPORTED);
      } else if (userIdRefused) {
        message.error(KEY_USER_CHOICE_UNSUPPORTED);
      } else {
        message.error(error instanceof Error ? error.message : 'Failed to create API key');
      }
    } finally {
      setCreating(false);
    }
  };

  const revokeKey = async (key: ApiKeyMetadata) => {
    try {
      await adminApi.delete<void>(`/v1/orgs/${key.org_id}/api-keys/${key.id}`);
      setKeys((current) => current.filter((candidate) => candidate.id !== key.id));
      setReloadKeys((value) => value + 1);
      message.success('API key revoked');
    } catch (error) {
      message.error(error instanceof Error ? error.message : 'Failed to revoke API key');
    }
  };

  const copySecret = async () => {
    if (!created) return;
    try {
      await navigator.clipboard.writeText(created.key.secret);
      message.success('API key copied');
    } catch {
      message.error('Could not copy the API key');
    }
  };

  const revokeButton = (key: ApiKeyMetadata) => (
    <Popconfirm
      title="Revoke this API key?"
      description="Clients using it will immediately lose access."
      okText="Revoke"
      okButtonProps={{ danger: true }}
      onConfirm={() => revokeKey(key)}
    >
      <Button
        danger
        type="text"
        size="small"
        icon={<IconTrash size={15} stroke={1.75} />}
        aria-label={`Revoke ${key.name}`}
      />
    </Popconfirm>
  );

  const columns: ColumnsType<ApiKeyMetadata> = [
    ...apiKeyColumns(keys),
    {
      title: '',
      key: 'actions',
      fixed: 'right',
      width: 64,
      align: 'right',
      render: (_, key) => key.revoked_at ? null : revokeButton(key),
    },
  ];

  const refreshButton = (
    <Tooltip title="Refresh API keys">
      <Button
        shape="circle"
        icon={<IconRefresh size={16} stroke={1.75} />}
        onClick={() => setReloadKeys((v) => v + 1)}
        loading={loading}
        disabled={!orgId}
        aria-label="Refresh API keys"
      />
    </Tooltip>
  );

  const createButton = (
    <Button
      type="primary"
      icon={<IconPlus size={16} stroke={1.75} />}
      onClick={openCreate}
      disabled={!orgId}
    >
      Create API key
    </Button>
  );

  return (
    <div>
      {!embedded ? (
        <PageHeader
          title="API Keys"
          subtitle="Organization-scoped credentials for the SPACE and E2B-compatible APIs"
          actions={
            <>
              {createButton}
              {refreshButton}
            </>
          }
        />
      ) : null}

      <div className="space-filter-bar" style={{ justifyContent: 'space-between' }}>
        <div style={{ flex: '1 1 320px', minWidth: 0 }}>
          <Select
            value={orgId}
            onChange={setOrgId}
            style={{ width: '100%', maxWidth: 320 }}
            placeholder="Select an organization"
            aria-label="Organization"
            options={organizations.map((organization) => ({
              label: organization.id === signedInOrg?.id ? `${organization.name} (mine)` : organization.name,
              value: organization.id,
            }))}
          />
        </div>
        <Space size={8} style={{ minHeight: 44 }}>
          <Switch
            size="small"
            checked={includeRevoked}
            onChange={setIncludeRevoked}
            aria-label="Show revoked keys"
          />
          <Text style={{ fontSize: 'var(--type-compact)' }}>Show revoked</Text>
        </Space>
        {embedded ? (
          <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
            {createButton}
            {refreshButton}
          </div>
        ) : null}
      </div>

      <SectionPanel noPadding>
        <ResponsiveRecords
          loading={loading && keys.length === 0}
          cards={() => keys.length === 0 ? (
            <div className="space-table-empty">No API keys for this organization</div>
          ) : keys.map((key) => (
            <ApiKeyCard key={key.id} item={key} action={revokeButton(key)} />
          ))}
        >
          <Table
            className="compact-table"
            rowKey="id"
            columns={columns}
            dataSource={keys}
            loading={loading}
            size="small"
            tableLayout="fixed"
            scroll={{ x: 960 }}
            pagination={false}
            locale={{ emptyText: 'No API keys for this organization' }}
          />
        </ResponsiveRecords>
      </SectionPanel>

      <Modal
        title={`Create an API key for ${orgName}`}
        open={createOpen}
        okText="Create"
        okButtonProps={{ disabled: !createAllowed }}
        confirmLoading={creating}
        onOk={() => form.submit()}
        onCancel={() => setCreateOpen(false)}
        destroyOnHidden
      >
        <Form form={form} layout="vertical" onFinish={createKey} preserve={false}>
          <Form.Item name="name" label="Name" rules={[{ required: true }, { max: 128 }]}>
            <Input placeholder="CI production" autoComplete="off" />
          </Form.Item>
          <Form.Item
            name="allowed_surfaces"
            label="Allowed APIs"
            rules={[{ required: true, message: 'Select at least one API' }]}
          >
            <Checkbox.Group
              options={[
                { label: 'E2B-compatible API', value: 'ecw' },
                { label: 'SPACE API', value: 'native' },
              ]}
            />
          </Form.Item>
          <Form.Item
            name="user_id"
            label="Acts as"
            rules={ownOrg ? [] : [{ required: true, message: 'Choose the user the key acts as' }]}
            extra={
              <Space size={4} wrap>
                <span>{actsAsExtra}</span>
                {orgUsersError ? (
                  <Button
                    type="link"
                    size="small"
                    style={{ padding: 0 }}
                    onClick={() => setReloadUsers((value) => value + 1)}
                  >
                    Retry
                  </Button>
                ) : null}
                {crossOrgUnsupported ? (
                  <Button
                    type="link"
                    size="small"
                    style={{ padding: 0 }}
                    onClick={() => setCrossOrgRefusedFor(null)}
                  >
                    Try again
                  </Button>
                ) : null}
              </Space>
            }
          >
            <Select
              allowClear
              showSearch
              optionFilterProp="label"
              loading={usersLoading}
              placeholder={ownOrg ? 'You (default)' : 'Choose a user'}
              options={(orgUsers ?? []).map((user) => ({
                label: user.display_name ? `${user.email} (${user.display_name})` : user.email,
                value: user.id,
              }))}
            />
          </Form.Item>
        </Form>
      </Modal>

      <Modal
        title={created ? `API key created for ${created.orgName}` : 'API key created'}
        open={created !== null}
        okText="Done"
        cancelButtonProps={{ style: { display: 'none' } }}
        onOk={() => setCreated(null)}
        onCancel={() => setCreated(null)}
        closable={false}
        mask={{ closable: false }}
      >
        <Alert
          type="warning"
          showIcon
          title="Copy this key now"
          description="SPACE stores only its hash. The key cannot be displayed again after this dialog closes."
          style={{ marginBottom: 16 }}
        />
        <Paragraph>
          <Text strong>{created?.key.api_key.name}</Text> acts as {created?.actsAs} in {created?.orgName}.
        </Paragraph>
        <Paragraph code className="space-mono" style={{ wordBreak: 'break-all' }}>
          {created?.key.secret}
        </Paragraph>
        <Button icon={<IconCopy size={15} stroke={1.75} />} onClick={copySecret}>
          Copy API key
        </Button>
      </Modal>
    </div>
  );
}

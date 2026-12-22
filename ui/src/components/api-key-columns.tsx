import type { ReactNode } from 'react';
import { Space, Tooltip, Typography } from 'antd';
import { IconInfoCircle } from '@tabler/icons-react';
import type { ColumnsType } from 'antd/es/table';

import { StatusPill } from './ui-primitives';
import { LAST_USED_CAVEAT, keyActorText } from '@/lib/api-keys';
import type { ApiKeyMetadata, ApiSurface } from '@/lib/types';

const { Text } = Typography;

function formatDate(value: string): string {
  return new Date(value).toLocaleString();
}

export function KeyId({ id }: { id: string }) {
  const label = id.length > 16 ? `${id.slice(0, 8)}…${id.slice(-4)}` : id;
  return (
    <Text className="space-mono" code copyable={{ text: id }}>
      <Tooltip title={id}><span aria-label={id}>{label}</span></Tooltip>
    </Text>
  );
}

function apiSurfaces(surfaces: ApiSurface[]) {
  return (
    <Space size={4} wrap>
      {(surfaces ?? []).map((surface) => (
        <StatusPill key={surface} tone={surface === 'native' ? 'info' : 'neutral'}>
          {surface === 'native' ? 'SPACE' : 'E2B-compatible'}
        </StatusPill>
      ))}
    </Space>
  );
}

function apiActor(key: ApiKeyMetadata) {
  const actor = keyActorText(key);
  return actor.recorded ? <span style={{ overflowWrap: 'anywhere' }}>{actor.text}</span> : <Text type="secondary">{actor.text}</Text>;
}

export function ApiKeyCard({ item, action }: { item: ApiKeyMetadata; action?: ReactNode }) {
  return (
    <div className="space-mobile-row">
      <div className="space-mobile-row-head">
        <div style={{ minWidth: 0, flex: 1 }}>
          <div style={{ fontWeight: 600, overflowWrap: 'anywhere' }}>{item.name}</div>
          <KeyId id={item.id} />
        </div>
        {item.revoked_at ? <StatusPill tone="negative">revoked</StatusPill> : action}
      </div>
      <div className="space-mobile-row-meta">{apiSurfaces(item.allowed_surfaces)}</div>
      <dl className="space-key-details">
        <dt>Acts as</dt>
        <dd>{apiActor(item)}</dd>
        <dt>Created</dt>
        <dd>{formatDate(item.created_at)}</dd>
        {item.revoked_at ? <><dt>Revoked</dt><dd>{formatDate(item.revoked_at)}</dd></> : null}
        {item.last_used_at !== undefined ? (
          <>
            <dt>Last used</dt>
            <dd>
              <Tooltip title={LAST_USED_CAVEAT} trigger={['click', 'focus', 'hover']}>
                <span tabIndex={0} style={{ cursor: 'help' }}>
                  {item.last_used_at ? formatDate(item.last_used_at) : 'Never'}{' '}
                  <IconInfoCircle size={13} stroke={1.75} aria-hidden="true" />
                </span>
              </Tooltip>
            </dd>
          </>
        ) : null}
      </dl>
    </div>
  );
}

export function apiKeyColumns(keys: readonly ApiKeyMetadata[]): ColumnsType<ApiKeyMetadata> {
  return [
    {
      title: 'Name',
      dataIndex: 'name',
      render: (name: string, key) => (
        <Space size={6} wrap>
          <span style={{ fontWeight: 500, overflowWrap: 'anywhere' }}>{name}</span>
          {key.revoked_at ? (
            <Tooltip title={`Revoked ${formatDate(key.revoked_at)}`}>
              <span style={{ display: 'inline-flex' }}>
                <StatusPill tone="negative">revoked</StatusPill>
              </span>
            </Tooltip>
          ) : null}
        </Space>
      ),
    },
    {
      title: 'Key ID',
      dataIndex: 'id',
      width: 156,
      render: (id: string) => <KeyId id={id} />,
    },
    {
      title: 'Allowed APIs',
      dataIndex: 'allowed_surfaces',
      width: 140,
      render: apiSurfaces,
    },
    {
      title: 'Acts as',
      dataIndex: 'created_by_email',
      render: (_, key) => apiActor(key),
    },
    { title: 'Created', dataIndex: 'created_at', width: 112, className: 'space-tabular', render: formatDate },
    {
      title: (
        <Tooltip title={LAST_USED_CAVEAT}>
          <Space size={4}>Last used <IconInfoCircle size={14} stroke={1.75} /></Space>
        </Tooltip>
      ),
      dataIndex: 'last_used_at',
      onCell: () => ({ className: 'space-tabular', 'data-label': 'Last used' }),
      width: 112,
      render: (value: string | null | undefined) => {
        if (value === undefined) return null;
        return value ? formatDate(value) : <Text type="secondary">Never</Text>;
      },
    },
    {
      title: 'Revoked',
      dataIndex: 'revoked_at',
      hidden: !keys.some((key) => key.revoked_at),
      width: 112,
      className: 'space-tabular',
      render: (value: string | null | undefined) => (value ? formatDate(value) : null),
    },
  ];
}

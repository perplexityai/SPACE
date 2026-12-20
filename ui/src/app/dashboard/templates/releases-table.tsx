import { useMemo } from 'react';
import { Link } from 'wouter';
import { Alert, Button, Input, Popconfirm, Space, Table, Tooltip, Typography } from 'antd';
import { IconSearch, IconTrash } from '@tabler/icons-react';
import { SectionPanel, StatusPill } from '@/components/ui-primitives';
import type { ColumnsType } from 'antd/es/table';
import { shortHash } from '@/lib/template-format';
import { releaseRowMatches, visibleTemplateTags } from '@/lib/template-list';
import { firstReadError } from '@/lib/template-reads';
import { tablePagination } from '@/lib/table-pagination';
import type { TemplateRelease, TemplateReleaseWarmPool } from '@/lib/types';
import {
  ReadErrorAlert, formatShortDateTime, matchesWarmPoolFilter, tableFilterOptions, warmPoolLabel, warmPoolTooltip,
} from './template-cells';
import type { TemplateActions } from './template-actions';
import type { TemplatesData } from './use-templates-data';
import { templateHref } from './links';

const { Text } = Typography;

interface Props {
  data: TemplatesData;
  actions: TemplateActions;
  templateName?: string;
  search: string;
  onSearch: (search: string) => void;
  highlight?: string | null;
  onClearHighlight?: () => void;
}

export default function ReleasesTable({ data, actions, templateName, search, onSearch, highlight, onClearHighlight }: Props) {
  const { templateReleases, loadingReleases, supportsClusterPools, canAdminTemplates, warmPoolPolicyCapabilities } = data;
  const { canManageTemplateReleases, templateOperationRunning, renderReleaseTagControls, openClusterPoolModal, handleDeleteRelease } = actions;

  const scoped = useMemo(
    () => (templateName ? templateReleases.filter((release) => release.template_name === templateName) : templateReleases),
    [templateReleases, templateName],
  );
  const focused = Boolean(highlight && onClearHighlight);
  const readError = firstReadError([{ loaded: data.releasesLoaded, error: data.releasesError }]);
  const shown = useMemo(
    () => (focused
      ? scoped.filter((release) => release.id === highlight)
      : scoped.filter((release) => releaseRowMatches(release, search))),
    [scoped, search, focused, highlight],
  );

  const releaseTemplateFilters = useMemo(
    () => tableFilterOptions(scoped.map((release) => release.template_name)),
    [scoped],
  );
  const releaseTagFilters = useMemo(
    () => tableFilterOptions(scoped.flatMap((release) => visibleTemplateTags(release.tags, release.content_hash))),
    [scoped],
  );

  const columns: ColumnsType<TemplateRelease> = [
    ...(templateName ? [] : [{
      title: 'Template',
      dataIndex: 'template_name',
      width: 260,
      defaultSortOrder: 'ascend' as const,
      filters: releaseTemplateFilters,
      filterSearch: true,
      onFilter: (value: unknown, record: TemplateRelease) => record.template_name === String(value),
      sorter: (a: TemplateRelease, b: TemplateRelease) => a.template_name.localeCompare(b.template_name),
      render: (value: string, record: TemplateRelease) => (
        <Space orientation="vertical" size={0} style={{ width: '100%' }}>
          <Link
            href={templateHref(value, 'releases')}
            style={{ fontWeight: 600, overflowWrap: 'anywhere', wordBreak: 'break-word' }}
          >
            {value}
          </Link>
          <Text type="secondary" style={{ fontSize: 12 }}>
            ({record.runtime || '-'})
          </Text>
        </Space>
      ),
    }]),
    {
      title: 'Tags',
      dataIndex: 'tags',
      width: 250,
      filters: releaseTagFilters,
      filterSearch: true,
      onFilter: (value, record) =>
        visibleTemplateTags(record.tags, record.content_hash).includes(String(value)),
      onCell: () => ({ style: { overflow: 'hidden' } }),
      render: (_tags: string[], record) => renderReleaseTagControls(record),
    },
    {
      title: 'Hash',
      dataIndex: 'content_hash',
      width: 125,
      render: (value: string, record) => (
        <Space size={4}>
          <Tooltip title={value}>
            <code>{shortHash(value)}</code>
          </Tooltip>
          {record.id === highlight ? <StatusPill tone="warning">searched</StatusPill> : null}
        </Space>
      ),
    },
    ...(templateName ? [{
      title: 'Runtime',
      dataIndex: 'runtime',
      width: 85,
      render: (value: string) => value || '-',
    }] : []),
    {
      title: 'Created',
      dataIndex: 'created_at',
      width: 130,
      sorter: (a, b) => Date.parse(a.created_at) - Date.parse(b.created_at),
      ...(templateName ? { defaultSortOrder: 'descend' as const } : {}),
      render: (value: string) => <span className="space-tabular">{formatShortDateTime(value)}</span>,
    },
    {
      title: 'Warm Pool',
      dataIndex: 'warm_pools',
      width: 190,
      filters: supportsClusterPools ? [
        { text: 'Enabled', value: 'enabled' },
        { text: 'Disabled', value: 'disabled' },
        { text: 'No pool', value: 'none' },
      ] : undefined,
      onFilter: supportsClusterPools
        ? (value, record) => matchesWarmPoolFilter(record.warm_pools, String(value))
        : undefined,
      render: (pools: TemplateReleaseWarmPool[], record) => {
        if (!supportsClusterPools) return <Text type="secondary">Kubernetes only</Text>;
        if (pools.length === 0) return <Text type="secondary">No warm pool</Text>;
        return (
          <Space wrap size={4}>
            {pools.map((pool) => {
              const tone = !pool.enabled
                ? 'neutral'
                : pool.managed_by === 'autoscaler'
                  ? 'positive'
                  : 'warning';
              const pill = (
                <StatusPill tone={tone}>
                  <span className="space-tabular">{warmPoolLabel(pool)} {pool.managed_by}</span>
                </StatusPill>
              );
              return (
                <Tooltip
                  key={pool.id}
                  title={warmPoolTooltip(pool, Boolean(warmPoolPolicyCapabilities.disk_capacity))}
                >
                  {canAdminTemplates ? (
                    <Button
                      type="text"
                      size="small"
                      aria-label={`Manage ${pool.managed_by} pool`}
                      onClick={() => openClusterPoolModal(record, pool.id)}
                      style={{ height: 'auto', padding: 0 }}
                    >
                      {pill}
                    </Button>
                  ) : (
                    <span style={{ display: 'inline-flex' }}>{pill}</span>
                  )}
                </Tooltip>
              );
            })}
          </Space>
        );
      },
    },
    {
      title: 'Actions',
      fixed: 'right',
      width: 140,
      render: (_, record) => {
        const deleteReleaseRunning = templateOperationRunning(`delete-release:${record.id}`);
        return (
          <Space size={4}>
            {supportsClusterPools ? (
              record.warm_pools.length === 0 ? (
                <Button type="text" size="small" onClick={() => openClusterPoolModal(record)}>
                  Create Pool
                </Button>
              ) : <Text type="secondary">Select pool</Text>
            ) : (
              <Text type="secondary">-</Text>
            )}
            {canManageTemplateReleases ? (
              <Popconfirm
                title={`Unpublish ${record.template_name}@${shortHash(record.content_hash)}?`}
                description="Node-local cached copies are not deleted."
                okText="Unpublish"
                okType="danger"
                disabled={record.warm_pools.length > 0 || deleteReleaseRunning}
                onConfirm={() => handleDeleteRelease(record)}
              >
                <Tooltip title={record.warm_pools.length > 0 ? 'Delete pool policy first' : 'Unpublish release'}>
                  <span style={{ display: 'inline-block' }}>
                    <Button
                      type="text"
                      size="small"
                      danger
                      disabled={record.warm_pools.length > 0 || deleteReleaseRunning}
                      icon={<IconTrash size={15} stroke={1.75} />}
                      loading={deleteReleaseRunning}
                      aria-label="Unpublish release"
                    />
                  </span>
                </Tooltip>
              </Popconfirm>
            ) : null}
          </Space>
        );
      },
    },
  ];

  return (
    <Space orientation="vertical" size={10} style={{ width: '100%' }}>
      {readError ? (
        <ReadErrorAlert what="the releases" error={readError} data={data} />
      ) : null}
      {focused && !readError ? (
        <Alert
          type={shown.length || !data.releasesLoaded ? 'info' : 'warning'}
          showIcon
          title={shown.length || !data.releasesLoaded
            ? 'Showing the release the search named.'
            : `The release the link names (${highlight}) is not one of this template's releases; it may have been unpublished.`}
          action={<Button size="small" onClick={onClearHighlight}>Show all releases</Button>}
        />
      ) : null}
      <div className="space-filter-bar" style={{ marginBottom: 0 }}>
        <Input
          disabled={focused}
          allowClear
          value={search}
          onChange={(event) => onSearch(event.target.value)}
          prefix={<IconSearch size={15} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} />}
          placeholder={templateName ? 'Search tag, hash or release ID' : 'Search template, tag, hash or release ID'}
          aria-label="Search releases"
          style={{ maxWidth: 420, width: '100%' }}
        />
      </div>
      <SectionPanel noPadding>
        <Table
          className="compact-table"
          columns={columns}
          dataSource={shown}
          rowKey="id"
          loading={loadingReleases}
          size="small"
          tableLayout="fixed"
          pagination={tablePagination('template releases')}
          scroll={{ x: templateName ? 980 : 1040 }}
          rowClassName={(record) => (record.id === highlight ? 'template-release-highlight' : '')}
        />
      </SectionPanel>
    </Space>
  );
}

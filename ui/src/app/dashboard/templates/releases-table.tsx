import { useMemo } from 'react';
import { Alert, Button, Input, Space, Table, Tooltip, Typography } from 'antd';
import { ConfirmAction } from '@/components/confirm-action';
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
import { BuildIdentity, useComparison } from './comparison';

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

  const { warning, tableClass, toggle, identityWidth, ratio, renderCoverage, summary, renderDetails, rowClass } = useComparison(data);
  const releaseKey = (release: TemplateRelease) => `${release.template_name}:${release.content_hash}`;
  // Ant retains the initially selected sorter, so keep the live ratio on the
  // row rather than closing over an inventory that may still be loading.
  const rows = shown.map((release) => ({ ...release, coverageRatio: ratio(releaseKey(release)) }));
  const columns: ColumnsType<typeof rows[number]> = [
    {
      title: templateName ? 'Hash' : 'Template',
      dataIndex: 'template_name',
      fixed: 'left',
      width: templateName ? 134 : identityWidth,
      filters: templateName ? undefined : releaseTemplateFilters,
      filterSearch: true,
      onFilter: (value, record) => record.template_name === String(value),
      sorter: templateName ? undefined : (a, b) => a.template_name.localeCompare(b.template_name),
      render: (name, record) => (
        <>
          <BuildIdentity name={templateName ? undefined : name} hash={record.content_hash} section="releases" />
          {!templateName && !summary && <Text type="secondary">{record.runtime || '-'}</Text>}
          {record.id === highlight ? <StatusPill tone="warning">searched</StatusPill> : null}
        </>
      ),
    },
    {
      title: 'Coverage',
      key: 'coverage',
      width: 194,
      defaultSortOrder: templateName ? undefined : 'ascend',
      sorter: (a, b) => a.coverageRatio - b.coverageRatio,
      render: (_, record) => renderCoverage(releaseKey(record)),
    },
    {
      title: 'Tags',
      dataIndex: 'tags',
      width: 184,
      filters: releaseTagFilters,
      filterSearch: true,
      onFilter: (value, record) =>
        visibleTemplateTags(record.tags, record.content_hash).includes(String(value)),
      onCell: () => ({ style: { overflow: 'hidden' } }),
      render: (_tags: string[], record) =>
        renderDetails(record.id, releaseKey(record), () => renderReleaseTagControls(record, summary)),
    },
    ...(templateName || summary ? [{
      title: 'Runtime',
      className: 'comparison-detail',
      dataIndex: 'runtime',
      width: 116,
      render: (value: string) => <>{summary && 'Runtime: '}{value || '-'}</>,
    }] : []),
    {
      title: 'Created',
      dataIndex: 'created_at',
      width: 146,
      sorter: (a, b) => Date.parse(a.created_at) - Date.parse(b.created_at),
      ...(templateName ? { defaultSortOrder: 'descend' as const } : {}),
      render: (value: string) => <span className="space-tabular">{summary && 'Created: '}{formatShortDateTime(value)}</span>,
    },
    {
      title: 'Warm Pool',
      dataIndex: 'warm_pools',
      hidden: !supportsClusterPools,
      width: 190,
      filters: [
        { text: 'Enabled', value: 'enabled' },
        { text: 'Disabled', value: 'disabled' },
        { text: 'No pool', value: 'none' },
      ],
      onFilter: (value, record) => matchesWarmPoolFilter(record.warm_pools, String(value)),
      render: (pools: TemplateReleaseWarmPool[], record) => {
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
      className: 'comparison-actions',
      hidden: !supportsClusterPools && !canManageTemplateReleases,
      width: 140,
      render: (_, record) => {
        const deleteReleaseRunning = templateOperationRunning(`delete-release:${record.id}`);
        return (
          <Space size={4} wrap>
            {supportsClusterPools ? (
              record.warm_pools.length === 0 ? (
                <Button type="text" size="small" onClick={() => openClusterPoolModal(record)}>
                  Create Pool
                </Button>
              ) : <Text type="secondary">Select pool</Text>
            ) : null}
            {canManageTemplateReleases && record.warm_pools.length > 0 ? (
              <Tooltip title="Delete pool policy first">
                <span style={{ display: 'inline-block' }}>
                  <Button type="text" size="small" danger disabled icon={<IconTrash size={15} stroke={1.75} />} aria-label="Unpublish release" />
                </span>
              </Tooltip>
            ) : canManageTemplateReleases ? (
              <ConfirmAction
                title="Unpublish release?"
                description={`Unpublish ${record.template_name}@${shortHash(record.content_hash)}. Node-local cached copies are not deleted.`}
                okText="Unpublish"
                okType="danger"
                onConfirm={() => handleDeleteRelease(record)}
              >
                <Button
                  type="text"
                  size="small"
                  danger
                  loading={deleteReleaseRunning}
                  aria-label="Unpublish release"
                >
                  Unpublish
                </Button>
              </ConfirmAction>
            ) : null}
          </Space>
        );
      },
    },
  ];

  return (
    <Space orientation="vertical" size={10} style={{ width: '100%' }}>
      {warning}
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
        {toggle}
      </div>
      <SectionPanel noPadding>
        <Table
          className={tableClass}
          columns={columns}
          dataSource={rows}
          rowKey="id"
          loading={loadingReleases}
          size="small"
          tableLayout="fixed"
          pagination={tablePagination('template releases')}
          scroll={{ x: (templateName ? 250 : identityWidth) + 524 + (supportsClusterPools ? 190 : 0) + (supportsClusterPools || canManageTemplateReleases ? 140 : 0) }}
          rowClassName={(record) => `${rowClass(record.id)} ${record.id === highlight ? 'template-release-highlight' : ''}`}
        />
      </SectionPanel>
    </Space>
  );
}

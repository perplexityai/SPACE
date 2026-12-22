import { useMemo } from 'react';
import { Button, Space, Table, Tooltip, Typography } from 'antd';
import { SectionPanel, StatusPill, stackColumns } from '@/components/ui-primitives';
import { LATEST_TAG, shortHash } from '@/lib/template-format';
import { visibleTemplateTags } from '@/lib/template-list';
import type { Template, TemplateRelease, TemplateReleaseWarmPool } from '@/lib/types';
import { warmPoolLabel, warmPoolTooltip } from './template-cells';
import WarmPoolPoliciesTable from './warm-pool-policies-table';
import type { TemplateActions } from './template-actions';
import type { TemplatesData } from './use-templates-data';

const { Text } = Typography;

interface PoolRow {
  key: string;
  release: TemplateRelease;
  pool: TemplateReleaseWarmPool;
}

interface Props {
  template: Template;
  // The release new sandboxes get by name (the `latest` holder), where a
  // new pool goes.
  current: TemplateRelease | null;
  data: TemplatesData;
  actions: TemplateActions;
}

// A template's warm pools on Kubernetes: its release pools and rolling
// policies. Other substrates have none.
export default function TemplatePool({ template, current, data, actions }: Props) {
  const { supportsClusterPools, canAdminTemplates, templateReleases, warmPoolPolicyCapabilities } = data;
  const rows = useMemo<PoolRow[]>(
    () => templateReleases
      .filter((release) => release.template_name === template.name)
      .flatMap((release) => release.warm_pools.map((pool) => ({ key: pool.id, release, pool }))),
    [templateReleases, template.name],
  );

  if (!supportsClusterPools) return <Text type="secondary">This substrate has no warm pools.</Text>;

  return (
    <Space orientation="vertical" size={16} style={{ width: '100%' }}>
      <SectionPanel
        title="Release pools"
        extra={canAdminTemplates && current && current.warm_pools.length === 0 ? (
          <Button size="small" onClick={() => actions.openClusterPoolModal(current)}>
            Create pool on {shortHash(current.content_hash)} ({LATEST_TAG})
          </Button>
        ) : null}
        noPadding
      >
        <Table<PoolRow>
          className="compact-table space-stacked-table"
          size="small"
          rowKey="key"
          dataSource={rows}
          scroll={{ x: 760 }}
          pagination={false}
          locale={{ emptyText: 'No warm pool on any of this template\'s releases' }}
          columns={stackColumns<PoolRow>([
            {
              title: 'Release',
              render: (_, row) => (
                <Space size={4} wrap>
                  <Tooltip title={row.release.content_hash}><code>{shortHash(row.release.content_hash)}</code></Tooltip>
                  {visibleTemplateTags(row.release.tags, row.release.content_hash).map((tag) => (
                    <StatusPill key={tag} tone={tag === LATEST_TAG ? 'positive' : 'info'}>{tag}</StatusPill>
                  ))}
                </Space>
              ),
            },
            {
              title: 'Pool',
              render: (_, row) => (
                <Tooltip title={warmPoolTooltip(row.pool, Boolean(warmPoolPolicyCapabilities.disk_capacity))}>
                  <span style={{ display: 'inline-flex' }}>
                    <StatusPill tone={!row.pool.enabled ? 'neutral' : row.pool.managed_by === 'autoscaler' ? 'accent' : 'warning'}>
                      {warmPoolLabel(row.pool)} {row.pool.managed_by}
                    </StatusPill>
                  </span>
                </Tooltip>
              ),
            },
            { title: 'Shape', render: (_, row) => `${row.pool.vcpu}c / ${row.pool.memory_mib} MiB` },
            { title: 'Warming', render: (_, row) => row.pool.warming_slots },
            { title: 'Claimed', render: (_, row) => row.pool.claimed_slots },
            { title: 'Namespace', render: (_, row) => row.pool.namespace },
            {
              title: 'Actions',
              width: 90,
              render: (_, row) => (canAdminTemplates ? (
                <Button type="text" size="small" onClick={() => actions.openClusterPoolModal(row.release, row.pool.id)}>
                  Manage
                </Button>
              ) : <Text type="secondary">—</Text>),
            },
          ])}
        />
      </SectionPanel>
      <div>
        <WarmPoolPoliciesTable data={data} actions={actions} templateName={template.name} />
      </div>
    </Space>
  );
}

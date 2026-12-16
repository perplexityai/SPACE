import { useMemo } from 'react';
import { Link } from 'wouter';
import { Button, Space, Table, Typography } from 'antd';
import { IconPlus } from '@tabler/icons-react';
import { StatusPill } from '@/components/ui-primitives';
import type { ColumnsType } from 'antd/es/table';
import type { WarmPoolPolicy } from '@/lib/types';
import type { TemplateActions } from './template-actions';
import type { TemplatesData } from './use-templates-data';
import { templateHref } from './links';

const { Text } = Typography;

interface Props {
  data: TemplatesData;
  actions: TemplateActions;
  templateName?: string;
}

export default function WarmPoolPoliciesTable({ data, actions, templateName }: Props) {
  const { warmPoolPolicies, warmPoolPolicyCapabilities, canAdminTemplates, loadingReleases } = data;
  const { openWarmPoolPolicyModal } = actions;
  const shown = useMemo(
    () => (templateName ? warmPoolPolicies.filter((policy) => policy.template_name === templateName) : warmPoolPolicies),
    [warmPoolPolicies, templateName],
  );

  const columns: ColumnsType<WarmPoolPolicy> = [
    ...(templateName ? [] : [{
      title: 'Template',
      dataIndex: 'template_name',
      width: 240,
      render: (value: string, record: WarmPoolPolicy) => (
        <Space orientation="vertical" size={0} style={{ width: '100%' }}>
          <Link
            href={templateHref(value, 'pool')}
            style={{ fontWeight: 600, overflowWrap: 'anywhere', wordBreak: 'break-word' }}
          >
            {value}
          </Link>
          <Text type="secondary" style={{ fontSize: 12 }}>({record.runtime})</Text>
        </Space>
      ),
    }]),
    {
      title: 'Shape',
      width: 140,
      render: (_, record) => (
        <Space orientation="vertical" size={0}>
          <span className="space-tabular">{record.vcpu}c / {record.memory_mib} MiB</span>
          {warmPoolPolicyCapabilities.disk_capacity ? (
            <Text type="secondary" className="space-tabular" style={{ fontSize: 12 }}>
              {record.disk_mib ? `${record.disk_mib} MiB disk` : 'Template disk'}
            </Text>
          ) : null}
        </Space>
      ),
    },
    ...(warmPoolPolicyCapabilities.disk_io ? [{
      title: 'Disk I/O',
      width: 200,
      render: (_: unknown, record: WarmPoolPolicy) => {
        const diskIo = warmPoolPolicyCapabilities.disk_io!;
        if (record.disk_io_max_operations_per_sec !== undefined
          && record.disk_io_max_bandwidth_mib_per_sec !== undefined) {
          return (
            <span className="space-tabular">
              {record.disk_io_max_operations_per_sec.toLocaleString()} IOPS / {record.disk_io_max_bandwidth_mib_per_sec} MiB/s
            </span>
          );
        }
        return (
          <Text type="secondary" className="space-tabular">
            Default ({diskIo.default_operations_per_sec.toLocaleString()} IOPS / {diskIo.default_bandwidth_mib_per_sec} MiB/s)
          </Text>
        );
      },
    }] : []),
    {
      title: 'Ready / release',
      width: 135,
      render: (_, record) => <span className="space-tabular">{record.min_ready_slots} - {record.max_ready_slots}</span>,
    },
    {
      title: 'Refill / tick',
      dataIndex: 'refill_per_tick',
      width: 105,
      render: (value: number) => <span className="space-tabular">{value}</span>,
    },
    {
      title: 'Warming slots',
      dataIndex: 'max_warming_slots',
      width: 120,
      render: (value: number) => <span className="space-tabular">{value}</span>,
    },
    {
      title: 'Retained releases',
      dataIndex: 'retain_releases',
      width: 135,
      render: (value: number) => <span className="space-tabular">{value}</span>,
    },
    {
      title: 'Baseline slots',
      width: 125,
      render: (_, record) => <span className="space-tabular">{record.min_ready_slots * record.retain_releases}</span>,
    },
    {
      title: 'Status',
      dataIndex: 'enabled',
      width: 105,
      render: (enabled: boolean) => (
        <StatusPill tone={enabled ? 'positive' : 'neutral'}>{enabled ? 'Enabled' : 'Disabled'}</StatusPill>
      ),
    },
    {
      title: 'Actions',
      width: 75,
      render: (_, record) => (
        canAdminTemplates ? (
          <Button type="text" size="small" onClick={() => openWarmPoolPolicyModal(record)}>
            Edit
          </Button>
        ) : <Text type="secondary">-</Text>
      ),
    },
  ];

  return (
    <Space orientation="vertical" size={12} style={{ width: '100%' }}>
      <div
        className="space-filter-bar"
        style={{
          backgroundColor: 'var(--bg-subtle)',
          border: 'none',
          marginBottom: 0,
          justifyContent: 'space-between',
        }}
      >
        <div style={{ minWidth: 0 }}>
          <div style={{ fontSize: 14, fontWeight: 600, color: 'var(--fg-primary)' }}>
            Rolling Warm Pool Policies
          </div>
          <Text type="secondary" style={{ fontSize: 12.5 }}>
            Deployment-like policies create release-specific pools; baseline is minimum ready slots multiplied by retained releases.
          </Text>
        </div>
        {canAdminTemplates ? (
          <Button
            type="primary"
            icon={<IconPlus size={15} stroke={1.75} />}
            onClick={() => openWarmPoolPolicyModal(null, templateName ?? null)}
          >
            New Policy
          </Button>
        ) : null}
      </div>
      <Table
        columns={columns}
        dataSource={shown}
        rowKey={(policy) => `${policy.template_name}:${policy.runtime}:${policy.vcpu}:${policy.memory_mib}`}
        loading={loadingReleases}
        size="small"
        tableLayout="fixed"
        pagination={false}
        scroll={{ x: 1080 }}
        locale={templateName ? { emptyText: 'No rolling policy for this template' } : undefined}
      />
    </Space>
  );
}

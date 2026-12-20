import { useMemo, useState } from 'react';
import { Link } from 'wouter';
import { Button, Drawer, Input, Select, Space, Table, Tooltip, Typography } from 'antd';
import { ConfirmAction } from '@/components/confirm-action';
import { IconDownload, IconSearch, IconTrash } from '@tabler/icons-react';
import { SectionPanel, StatusPill, stackColumns } from '@/components/ui-primitives';
import type { ColumnsType } from 'antd/es/table';
import { shortHash } from '@/lib/template-format';
import { releaseRowMatches } from '@/lib/template-list';
import { tablePagination } from '@/lib/table-pagination';
import {
  NodeSnapshotIcon, formatShortDateTime, renderDiskCell, roleTone, shortNodeIdentity, tableFilterOptions,
} from './template-cells';
import type { TemplateActions } from './template-actions';
import type { TemplateAvailabilityRow, TemplateNodeAvailability, TemplatesData } from './use-templates-data';
import { BuildIdentity, useComparison } from './comparison';

const { Text } = Typography;

type DrawerNodeFilter = 'holding' | 'with_base_snapshot';

interface Props {
  data: TemplatesData;
  actions: TemplateActions;
  templateName?: string;
  search: string;
  onSearch: (search: string) => void;
}

function formatSnapshotSummary(availability: TemplateNodeAvailability): string {
  if (availability.snapshots.length === 0) return 'None';
  const shapes = Array.from(
    new Set(availability.snapshots.map((snapshot) => `${snapshot.vcpu}c / ${snapshot.memory_mib} MiB`)),
  );
  return shapes.join(', ');
}

export default function NodeAvailabilityTable({ data, actions, templateName, search, onSearch }: Props) {
  const { availabilityRows, inventoryError, inventoryLoaded, loadingInventory, templateCapableNodes } = data;
  const { renderReleaseTagControls, templateOperationRunning, handleDeleteTemplateFromNode, openPullModal } = actions;

  const [inspectedKey, setInspectedKey] = useState<string | null>(null);
  const [drawerSearch, setDrawerSearch] = useState('');
  const [drawerFilter, setDrawerFilter] = useState<DrawerNodeFilter>('holding');

  const { fleetReachable, warning, tableClass, toggle, identityWidth, ratio, renderCoverage, summary, renderDetails, rowClass } = useComparison(data);

  const scoped = useMemo(
    () => (templateName ? availabilityRows.filter((row) => row.name === templateName) : availabilityRows),
    [availabilityRows, templateName],
  );
  const shown = useMemo(() => {
    const query = search.trim().toLowerCase();
    return scoped.filter((row) => releaseRowMatches({ template_name: row.name, content_hash: row.content_hash, tags: row.tags }, search)
      || row.nodes.some((availability) => shortNodeIdentity(availability.node).toLowerCase().includes(query)));
  }, [scoped, search]);

  const inspectedRow = useMemo(
    () => (inspectedKey ? availabilityRows.find((row) => row.key === inspectedKey) ?? null : null),
    [availabilityRows, inspectedKey],
  );

  const openInspector = (row: TemplateAvailabilityRow) => {
    setInspectedKey(row.key);
    setDrawerSearch('');
    setDrawerFilter('holding');
  };

  const closeInspector = () => {
    setInspectedKey(null);
    setDrawerSearch('');
    setDrawerFilter('holding');
  };

  const inspectedNodes = useMemo(() => {
    if (!inspectedRow) return [];
    const needle = drawerSearch.trim().toLowerCase();
    return [...inspectedRow.nodes]
      .filter((availability) => {
        if (drawerFilter === 'with_base_snapshot' && availability.snapshots.length === 0) return false;
        if (!needle) return true;
        const node = availability.node;
        return [
          shortNodeIdentity(node),
          node.name,
          node.id,
          node.address,
          node.role,
          node.managed_by,
        ].some((value) => value?.toLowerCase().includes(needle));
      })
      .sort((a, b) => shortNodeIdentity(a.node).localeCompare(shortNodeIdentity(b.node)));
  }, [inspectedRow, drawerSearch, drawerFilter]);

  const inspectedWithSnapCount = useMemo(
    () => (inspectedRow ? inspectedRow.nodes.filter((availability) => availability.snapshots.length > 0).length : 0),
    [inspectedRow],
  );

  const inspectedHasPullTarget = useMemo(() => {
    if (!inspectedRow) return false;
    const existingIds = new Set(inspectedRow.nodes.map((availability) => availability.node.id));
    return templateCapableNodes.some((node) => !existingIds.has(node.id));
  }, [inspectedRow, templateCapableNodes]);

  const inventoryTemplateFilters = useMemo(() => tableFilterOptions(scoped.map((row) => row.name)), [scoped]);
  const inventoryTagFilters = useMemo(() => tableFilterOptions(scoped.flatMap((row) => row.tags)), [scoped]);

  if (inventoryError && !inventoryLoaded) return warning;
  const inspectButton = (record: TemplateAvailabilityRow) => record.nodes.length > 0 && (
    <Button type="link" size="small" onClick={() => openInspector(record)}>
      Inspect nodes
    </Button>
  );
  const rows = shown.map((row) => ({ ...row, coverageRatio: ratio(row.key) }));
  const columns: ColumnsType<typeof rows[number]> = [
    {
      title: templateName ? 'Hash' : 'Template',
      dataIndex: 'name',
      fixed: 'left',
      width: templateName ? 134 : identityWidth,
      filters: templateName ? undefined : inventoryTemplateFilters,
      filterSearch: true,
      onFilter: (value, record) => record.name === String(value),
      sorter: (a, b) => templateName
        ? (a.content_hash ?? '').localeCompare(b.content_hash ?? '')
        : a.name.localeCompare(b.name),
      render: (name, record) => (
        <BuildIdentity name={templateName ? undefined : name} hash={record.content_hash} section="nodes" />
      ),
    },
    {
      title: 'Coverage',
      key: 'coverage',
      width: 194,
      defaultSortOrder: 'ascend',
      sorter: (a, b) => a.coverageRatio - b.coverageRatio,
      render: (_, record) => renderCoverage(record.key),
    },
    {
      title: 'Tags',
      dataIndex: 'tags',
      width: 184,
      filters: inventoryTagFilters,
      filterSearch: true,
      onFilter: (value, record) => record.tags.includes(String(value)),
      onCell: () => ({ style: { overflow: 'hidden' } }),
      render: (_tags: string[], record) => renderDetails(
        record.key,
        record.key,
        () => record.release ? renderReleaseTagControls(record.release, summary) : <Text type="secondary">unpublished</Text>,
        inspectButton(record),
      ),
    },
    {
      title: 'Runtime',
      className: 'comparison-detail',
      dataIndex: 'runtime',
      width: 98,
      render: (value: string | null) => <>{summary && 'Runtime: '}{value || '-'}</>,
    },
    {
      title: 'Built',
      className: 'comparison-detail',
      dataIndex: 'build_date',
      width: 132,
      render: (value: string | null) => <span className="space-tabular">{summary && 'Built: '}{value ? formatShortDateTime(value) : '-'}</span>,
    },
    {
      title: 'Disk',
      className: 'comparison-detail',
      dataIndex: 'disk_size_mb',
      width: 88,
      render: (_, record) => <>{summary && 'Disk: '}{renderDiskCell(record)}</>,
    },
    {
      title: 'Actions',
      className: 'comparison-actions',
      key: 'actions',
      width: 130,
      onHeaderCell: () => ({ style: { whiteSpace: 'nowrap' } }),
      render: (_, record) => {
        const existingNodeIds = new Set(record.nodes.map((availability) => availability.node.id));
        const hasTarget = templateCapableNodes.some((node) => !existingNodeIds.has(node.id));
        return (
          <Space size={4} wrap>
            {!summary && inspectButton(record)}
            <Tooltip title={hasTarget ? 'Pull to node' : 'No eligible target node'}>
              <Button
                type="text"
                size="small"
                icon={<IconDownload size={15} stroke={1.75} />}
                disabled={!hasTarget}
                loading={templateOperationRunning(`pull:${record.key}`)}
                aria-label="Pull to node"
                onClick={() => openPullModal(record)}
              >
                Pull
              </Button>
            </Tooltip>
          </Space>
        );
      },
    },
  ];

  const drawerColumns: ColumnsType<TemplateNodeAvailability> = [
    {
      title: 'Node',
      key: 'node',
      width: 240,
      render: (_, availability) => {
        const node = availability.node;
        const label = shortNodeIdentity(node);
        return (
          <Space orientation="vertical" size={0}>
            <Link href={`/dashboard/nodes/${node.id}`} style={{ fontWeight: 500 }}>
              <code className="space-mono" style={{ fontSize: 'var(--type-compact)' }}>{label}</code>
            </Link>
            {node.address ? (
              <Text type="secondary" className="space-mono" style={{ fontSize: 'var(--type-caption)' }}>
                {node.address}
              </Text>
            ) : null}
          </Space>
        );
      },
    },
    {
      title: 'Role',
      key: 'role',
      width: 130,
      render: (_, availability) => (
        <Space size={4} wrap>
          <StatusPill tone={roleTone(availability.node.role)}>{availability.node.role}</StatusPill>
          {availability.node.managed_by !== 'space' ? (
            <StatusPill tone="neutral">{availability.node.managed_by}</StatusPill>
          ) : null}
        </Space>
      ),
    },
    {
      title: 'Base snapshot',
      key: 'snapshot',
      render: (_, availability) => (
        <Space size={6} align="center">
          <NodeSnapshotIcon availability={availability} />
          <Text
            type={availability.snapshots.length > 0 ? undefined : 'secondary'}
            className="space-tabular"
            style={{ fontSize: 'var(--type-compact)' }}
          >
            {formatSnapshotSummary(availability)}
          </Text>
        </Space>
      ),
    },
    {
      title: 'Action',
      key: 'action',
      width: 110,
      align: 'right',
      render: (_, availability) => {
        if (!inspectedRow) return null;
        const node = availability.node;
        if (node.managed_by !== 'space') {
          return <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>{node.managed_by}</Text>;
        }
        return (
          <ConfirmAction
            title="Evict template from node?"
            description={`Evict ${inspectedRow.name}@${shortHash(inspectedRow.content_hash)} from ${node.name || node.node_api_endpoint || node.id}. Other nodes keep their copies.`}
            okText="Evict"
            okType="danger"
            onConfirm={() => handleDeleteTemplateFromNode(inspectedRow, node)}
          >
            <Button
              type="text"
              size="small"
              danger
              icon={<IconTrash size={14} stroke={1.75} />}
              loading={templateOperationRunning(`delete:${inspectedRow.key}:${node.id}`)}
              aria-label={`Evict from ${node.name || node.node_api_endpoint || node.id}`}
            >
              Evict
            </Button>
          </ConfirmAction>
        );
      },
    },
  ];

  return (
    <Space orientation="vertical" size={10} style={{ width: '100%' }}>
      {warning}
      <div className="space-filter-bar" style={{ marginBottom: 0 }}>
        <Input
          allowClear
          value={search}
          onChange={(event) => onSearch(event.target.value)}
          prefix={<IconSearch size={15} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} />}
          placeholder={templateName ? 'Search tag, hash or node' : 'Search template, tag, hash or node'}
          aria-label="Search node copies"
          style={{ maxWidth: 420, width: '100%' }}
        />
        {fleetReachable.total > 0 ? (
          <Text type="secondary" className="space-tabular" style={{ marginLeft: 'auto', fontSize: 'var(--type-compact)' }}>
            {fleetReachable.workers} reachable workers · {fleetReachable.total} reachable nodes
          </Text>
        ) : null}
        {toggle}
      </div>
      <SectionPanel noPadding>
        <Table
          className={tableClass}
          rowClassName={(record) => rowClass(record.key)}
          columns={columns}
          dataSource={rows}
          rowKey="key"
          loading={loadingInventory}
          size="small"
          tableLayout="fixed"
          pagination={tablePagination('template builds')}
          scroll={{ x: (templateName ? 134 : identityWidth) + 826 }}
          locale={{
            emptyText: search.trim()
              ? 'No node copies match this search'
              : templateName ? 'No reachable node reports a copy of this template' : undefined,
          }}
        />
      </SectionPanel>

      <Drawer
        title={inspectedRow ? (
          <span style={{ overflowWrap: 'anywhere' }}>
            {inspectedRow.name}
            <code className="space-mono" style={{ display: 'block', fontSize: 'var(--type-compact)', color: 'var(--fg-secondary)' }}>
              {shortHash(inspectedRow.content_hash)}
            </code>
          </span>
        ) : 'Inspect nodes'}
        open={inspectedRow !== null}
        onClose={closeInspector}
        size={720}
      >
        {inspectedRow ? (
          <Space orientation="vertical" size={12} style={{ width: '100%' }}>
            <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
              <StatusPill tone="info">
                <span className="space-tabular">{inspectedRow.nodes.length} holding</span>
              </StatusPill>
              <StatusPill tone={inspectedWithSnapCount > 0 ? 'positive' : 'neutral'}>
                <span className="space-tabular">{inspectedWithSnapCount} with base snapshot</span>
              </StatusPill>
              {fleetReachable.workers > 0 ? (
                <Text type="secondary" className="space-tabular" style={{ fontSize: 'var(--type-compact)' }}>
                  {inspectedRow.nodes.filter((a) => a.node.role === 'worker').length} / {fleetReachable.workers} reachable workers
                </Text>
              ) : null}
              <Button
                size="small"
                icon={<IconDownload size={14} stroke={1.75} />}
                disabled={!inspectedHasPullTarget}
                loading={templateOperationRunning(`pull:${inspectedRow.key}`)}
                onClick={() => openPullModal(inspectedRow)}
              >
                Pull to node
              </Button>
            </div>

            <div className="space-filter-bar" style={{ marginBottom: 0 }}>
              <Input
                allowClear
                value={drawerSearch}
                onChange={(event) => setDrawerSearch(event.target.value)}
                prefix={<IconSearch size={15} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} />}
                placeholder="Search node name, address, or ID"
                aria-label="Search nodes holding template"
                style={{ flex: '1 1 240px', minWidth: 0 }}
              />
              <Select<DrawerNodeFilter>
                value={drawerFilter}
                onChange={setDrawerFilter}
                style={{ width: 200 }}
                aria-label="Filter holding nodes"
                options={[
                  { value: 'holding', label: `Holding (${inspectedRow.nodes.length})` },
                  { value: 'with_base_snapshot', label: `With base snapshot (${inspectedWithSnapCount})` },
                ]}
              />
            </div>

            <Table
              className="space-stacked-table"
              columns={stackColumns(drawerColumns)}
              scroll={{ x: 640 }}
              dataSource={inspectedNodes}
              rowKey={(availability) => availability.node.id}
              size="small"
              pagination={tablePagination('nodes', 25)}
              locale={{
                emptyText: drawerSearch || drawerFilter !== 'holding'
                  ? 'No holding nodes match these filters'
                  : 'No nodes hold this build',
              }}
            />
          </Space>
        ) : null}
      </Drawer>
    </Space>
  );
}

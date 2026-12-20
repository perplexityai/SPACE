import { useEffect, useMemo, useState } from 'react';
import { Link } from 'wouter';
import { Button, Drawer, Input, Popconfirm, Select, Space, Table, Tooltip, Typography } from 'antd';
import { IconDownload, IconSearch, IconServer, IconTrash } from '@tabler/icons-react';
import { SectionPanel, StatusPill, type SemanticTone } from '@/components/ui-primitives';
import type { ColumnsType } from 'antd/es/table';
import { shortHash } from '@/lib/template-format';
import { releaseRowMatches } from '@/lib/template-list';
import { tablePagination } from '@/lib/table-pagination';
import {
  NodeSnapshotIcon, formatShortDateTime, renderDiskCell, roleTone, shortNodeIdentity, tableFilterOptions,
} from './template-cells';
import type { TemplateActions } from './template-actions';
import type { TemplateAvailabilityRow, TemplateNodeAvailability, TemplatesData } from './use-templates-data';
import { templateHref } from './links';

const { Text } = Typography;

type DrawerNodeFilter = 'holding' | 'with_base_snapshot';

interface Props {
  data: TemplatesData;
  actions: TemplateActions;
  templateName?: string;
  search: string;
  onSearch: (search: string) => void;
}

function coverageTone(holding: number, denominator: number): SemanticTone {
  if (holding <= 0) return 'neutral';
  if (denominator <= 0) return 'info';
  const ratio = holding / denominator;
  if (ratio >= 0.999) return 'positive';
  if (ratio >= 0.5) return 'info';
  return 'warning';
}

function formatSnapshotSummary(availability: TemplateNodeAvailability): string {
  if (availability.snapshots.length === 0) return 'None';
  const shapes = Array.from(
    new Set(availability.snapshots.map((snapshot) => `${snapshot.vcpu}c / ${snapshot.memory_mib} MiB`)),
  );
  return shapes.join(', ');
}

export default function NodeAvailabilityTable({ data, actions, templateName, search, onSearch }: Props) {
  const { availabilityRows, inventory, loadingInventory, templateCapableNodes, ensureInventory } = data;
  const { renderReleaseTagControls, templateOperationRunning, handleDeleteTemplateFromNode, openPullModal } = actions;

  const [inspectedKey, setInspectedKey] = useState<string | null>(null);
  const [drawerSearch, setDrawerSearch] = useState('');
  const [drawerFilter, setDrawerFilter] = useState<DrawerNodeFilter>('holding');

  useEffect(() => {
    ensureInventory();
  }, []);

  const fleetReachable = useMemo(() => {
    let workers = 0;
    let total = 0;
    for (const entry of inventory) {
      if (!entry.reachable || entry.error) continue;
      total += 1;
      if (entry.node.role === 'worker') workers += 1;
    }
    return { workers, total };
  }, [inventory]);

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

  const columns: ColumnsType<TemplateAvailabilityRow> = [
    ...(templateName ? [] : [{
      title: 'Template',
      dataIndex: 'name',
      width: 142,
      filters: inventoryTemplateFilters,
      filterSearch: true,
      onFilter: (value: unknown, record: TemplateAvailabilityRow) => record.name === String(value),
      render: (value: string) => (
        <Link
          href={templateHref(value, 'nodes')}
          style={{ fontWeight: 600, overflowWrap: 'anywhere', wordBreak: 'break-word' }}
        >
          {value}
        </Link>
      ),
    }]),
    {
      title: 'Tags',
      dataIndex: 'tags',
      width: 184,
      filters: inventoryTagFilters,
      filterSearch: true,
      onFilter: (value, record) => record.tags.includes(String(value)),
      onCell: () => ({ style: { overflow: 'hidden' } }),
      render: (_tags: string[], record) =>
        record.release ? renderReleaseTagControls(record.release) : <Text type="secondary">unpublished</Text>,
    },
    {
      title: 'Hash',
      dataIndex: 'content_hash',
      width: 102,
      render: (value: string | null) => (
        value ? (
          <Tooltip title={value}>
            <code style={{ whiteSpace: 'nowrap' }}>{shortHash(value)}</code>
          </Tooltip>
        ) : <code style={{ whiteSpace: 'nowrap' }}>{shortHash(value)}</code>
      ),
    },
    {
      title: 'Runtime',
      dataIndex: 'runtime',
      width: 64,
      render: (value: string | null) => <span style={{ whiteSpace: 'nowrap' }}>{value || '-'}</span>,
    },
    {
      title: 'Built',
      dataIndex: 'build_date',
      width: 102,
      render: (value: string | null) => (value ? <span className="space-tabular" style={{ whiteSpace: 'nowrap' }}>{formatShortDateTime(value)}</span> : '-'),
    },
    {
      title: 'Disk',
      dataIndex: 'disk_size_mb',
      width: 66,
      render: (_, record) => renderDiskCell(record),
    },
    {
      title: 'Coverage',
      key: 'coverage',
      width: 198,
      render: (_, record) => {
        const holdingCount = record.nodes.length;
        if (holdingCount === 0) return <Text type="secondary">No nodes</Text>;

        const holdingWorkers = record.nodes.filter((availability) => availability.node.role === 'worker').length;
        const withBaseSnap = record.nodes.filter((availability) => availability.snapshots.length > 0).length;

        const useWorkersRatio = fleetReachable.workers > 0 && holdingWorkers > 0;
        const numerator = useWorkersRatio ? holdingWorkers : holdingCount;
        const denominator = useWorkersRatio ? fleetReachable.workers : fleetReachable.total;
        const pct = denominator > 0 ? Math.min(100, Math.round((numerator / denominator) * 100)) : null;

        const ratioText = denominator > 0
          ? `${numerator} / ${denominator} ${useWorkersRatio ? 'workers' : 'nodes'} (${pct}%)`
          : `${holdingCount} ${holdingCount === 1 ? 'node' : 'nodes'}`;

        const tooltipLines = [
          `${holdingCount} reachable ${holdingCount === 1 ? 'node' : 'nodes'} holding this build`,
          fleetReachable.workers > 0 ? `${holdingWorkers} of ${fleetReachable.workers} reachable workers` : null,
          `${withBaseSnap} with observed base snapshot`,
        ].filter(Boolean).join('\n');

        return (
          <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'nowrap', minWidth: 0 }}>
            <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{tooltipLines}</span>}>
              <button
                type="button"
                onClick={() => openInspector(record)}
                style={{
                  background: 'none',
                  border: 'none',
                  padding: 0,
                  cursor: 'pointer',
                  display: 'inline-flex',
                  alignItems: 'center',
                  gap: 6,
                  flexShrink: 0,
                }}
              >
                <StatusPill tone={coverageTone(numerator, denominator)}>
                  <span className="space-tabular" style={{ whiteSpace: 'nowrap' }}>{ratioText}</span>
                </StatusPill>
              </button>
            </Tooltip>
            {withBaseSnap > 0 ? (
              <Text type="secondary" className="space-tabular" style={{ fontSize: 12, whiteSpace: 'nowrap' }}>
                {withBaseSnap} snap
              </Text>
            ) : null}
          </div>
        );
      },
    },
    {
      title: <span style={{ whiteSpace: 'nowrap' }}>Actions</span>,
      key: 'actions',
      width: 174,
      onHeaderCell: () => ({ style: { whiteSpace: 'nowrap' } }),
      render: (_, record) => {
        const existingNodeIds = new Set(record.nodes.map((availability) => availability.node.id));
        const hasTarget = templateCapableNodes.some((node) => !existingNodeIds.has(node.id));
        return (
          <Space size={4} style={{ whiteSpace: 'nowrap' }}>
            {record.nodes.length > 0 ? (
              <Button
                type="link"
                size="small"
                style={{ padding: '0 4px', whiteSpace: 'nowrap' }}
                onClick={() => openInspector(record)}
              >
                Inspect nodes
              </Button>
            ) : null}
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
              <code className="space-mono" style={{ fontSize: 12.5 }}>{label}</code>
            </Link>
            {node.address ? (
              <Text type="secondary" className="space-mono" style={{ fontSize: 11.5 }}>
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
            style={{ fontSize: 12.5 }}
          >
            {formatSnapshotSummary(availability)}
          </Text>
        </Space>
      ),
    },
    {
      title: <span style={{ whiteSpace: 'nowrap' }}>Action</span>,
      key: 'action',
      width: 110,
      align: 'right',
      render: (_, availability) => {
        if (!inspectedRow) return null;
        const node = availability.node;
        if (node.managed_by !== 'space') {
          return <Text type="secondary" style={{ fontSize: 12 }}>{node.managed_by}</Text>;
        }
        return (
          <Popconfirm
            title={`Delete ${inspectedRow.name}@${shortHash(inspectedRow.content_hash)} from ${node.name || node.node_api_endpoint || node.id}?`}
            okText="Delete"
            okType="danger"
            placement="topRight"
            onConfirm={() => handleDeleteTemplateFromNode(inspectedRow, node)}
          >
            <Button
              type="text"
              size="small"
              danger
              icon={<IconTrash size={14} stroke={1.75} />}
              loading={templateOperationRunning(`delete:${inspectedRow.key}:${node.id}`)}
              aria-label="Delete from node"
            >
              Evict
            </Button>
          </Popconfirm>
        );
      },
    },
  ];

  return (
    <Space orientation="vertical" size={10} style={{ width: '100%' }}>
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
          <Text type="secondary" className="space-tabular" style={{ marginLeft: 'auto', fontSize: 12.5 }}>
            {fleetReachable.workers} reachable workers · {fleetReachable.total} reachable nodes
          </Text>
        ) : null}
      </div>
      <SectionPanel noPadding>
        <Table
          className="compact-table"
          columns={columns}
          dataSource={shown}
          rowKey="key"
          loading={loadingInventory}
          size="small"
          tableLayout="fixed"
          pagination={tablePagination('template builds')}
          scroll={{ x: 960 }}
          locale={{ emptyText: templateName ? 'No reachable node reports a copy of this template' : undefined }}
        />
      </SectionPanel>

      <Drawer
        title={
          inspectedRow ? (
            <Space size={8} align="center">
              <IconServer size={16} stroke={1.75} />
              <span>
                {inspectedRow.name}
                <code className="space-mono" style={{ marginLeft: 4, fontSize: 12.5 }}>
                  @{shortHash(inspectedRow.content_hash)}
                </code>
              </span>
            </Space>
          ) : 'Inspect nodes'
        }
        open={inspectedRow !== null}
        onClose={closeInspector}
        size={720}
        extra={
          inspectedRow ? (
            <Button
              size="small"
              icon={<IconDownload size={14} stroke={1.75} />}
              disabled={!inspectedHasPullTarget}
              loading={templateOperationRunning(`pull:${inspectedRow.key}`)}
              onClick={() => openPullModal(inspectedRow)}
            >
              Pull to node
            </Button>
          ) : null
        }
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
                <Text type="secondary" className="space-tabular" style={{ fontSize: 12.5 }}>
                  {inspectedRow.nodes.filter((a) => a.node.role === 'worker').length} / {fleetReachable.workers} reachable workers
                </Text>
              ) : null}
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
              columns={drawerColumns}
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

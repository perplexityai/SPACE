import { useMemo } from 'react';
import { Link } from 'wouter';
import { Alert, Button, Input, Pagination, Select, Space, Spin, Table, Tooltip, Typography } from 'antd';
import { ConfirmAction } from '@/components/confirm-action';
import { IconCircleCheck, IconClock, IconRefresh, IconSearch, IconTrash } from '@tabler/icons-react';
import { SectionPanel, StatusPill } from '@/components/ui-primitives';
import { compactNetworkPolicyLabel } from '@/components/network-policy-designer';
import NetworkPolicyGenerationTag from '@/components/network-policy-generation-tag';
import type { ColumnsType, SorterResult } from 'antd/es/table/interface';
import { LATEST_TAG, shortHash } from '@/lib/template-format';
import {
  BUILD_BUCKETS,
  DEFAULT_LIST_STATE,
  PAGE_SIZES,
  buildsToRead,
  clampPage,
  filterTemplateRows,
  listEmptyText,
  needsEveryBuild,
  releaseMatches,
  sortTemplateRows,
  templateListRows,
  withListChange,
  type FilteredRow,
  type LatestBuild,
  type SortKey,
  type TemplateListState,
} from '@/lib/template-list';
import { orgOptionLabels } from '@/lib/org-filter';
import { firstReadError } from '@/lib/template-reads';
import type { Organization } from '@/lib/types';
import { LatestBuildCell, ReadErrorAlert } from './template-cells';
import type { TemplateActions } from './template-actions';
import type { TemplatesData } from './use-templates-data';
import { useLatestBuilds } from './use-latest-builds';
import { templateHref } from './links';

const { Text } = Typography;
const NO_BUILDS: ReadonlyMap<string, LatestBuild> = new Map();
const SYSTEM_TEMPLATES = new Set(['seed', 'code-runtime']);
const RELEASE_MATCHES_SHOWN = 5;

interface Props {
  onRebuild: () => void;
  data: TemplatesData;
  actions: TemplateActions;
  state: TemplateListState;
  onChange: (state: TemplateListState) => void;
  orgs: Organization[] | null;
}

export default function TemplatesList({ data, actions, state, onChange, orgs, onRebuild }: Props) {
  const {
    templates, templateReleases, releasesLoaded, inventory, inventoryLoaded, inventoryError, warmPoolPolicies, supportsClusterPools,
    loadingTemplates, refreshGeneration, templatesLoaded, templatesError, releasesError,
  } = data;
  const templatesReadError = firstReadError([{ loaded: templatesLoaded, error: templatesError }]);
  const releasesReadError = firstReadError([{ loaded: releasesLoaded, error: releasesError }]);
  const { handleDelete, templateOperationRunning } = actions;
  const change = (next: Partial<TemplateListState>) => onChange(withListChange(state, next));

  const orgNames = useMemo(() => new Map(orgOptionLabels(orgs ?? []).map((option) => [option.value, option.label])), [orgs]);
  const orgLabel = (orgId: string | null) => (orgId === null ? 'System' : orgNames.get(orgId) ?? orgId.slice(0, 8));

  const rows = useMemo(() => templateListRows({
    templates,
    releases: templateReleases,
    releasesLoaded,
    inventory,
    inventoryLoaded,
    policies: warmPoolPolicies,
    clusterPools: supportsClusterPools,
    latestTag: LATEST_TAG,
  }), [templates, templateReleases, releasesLoaded, inventory, inventoryLoaded, warmPoolPolicies, supportsClusterPools]);

  const matches = useMemo(() => releaseMatches(templateReleases, state.q), [templateReleases, state.q]);
  const candidates = useMemo(
    () => filterTemplateRows(rows, { ...state, build: null }, NO_BUILDS, matches).rows,
    [rows, state, matches],
  );
  const everyBuild = needsEveryBuild(state);
  const sortedCandidates = useMemo(
    () => (everyBuild ? candidates : sortTemplateRows(candidates, state, NO_BUILDS, orgLabel)),
    [candidates, everyBuild, state.sort, state.order, orgNames],
  );
  const pageOf = (list: FilteredRow[]) => {
    const page = clampPage(state.page, state.size, list.length);
    return list.slice((page - 1) * state.size, page * state.size);
  };
  const wanted = buildsToRead(pageOf(sortedCandidates), candidates, state);
  const { builds, unsupported: buildsUnsupported, retryable, retry } = useLatestBuilds(wanted, refreshGeneration);

  const filtered = useMemo(
    () => (everyBuild ? filterTemplateRows(rows, state, builds, matches) : { rows: sortedCandidates, pendingBuilds: 0, unreadBuilds: 0 }),
    [everyBuild, rows, state, builds, matches, sortedCandidates],
  );
  const shown = useMemo(
    () => (everyBuild ? sortTemplateRows(filtered.rows, state, builds, orgLabel) : filtered.rows),
    [everyBuild, filtered, state.sort, state.order, builds, orgNames],
  );
  const page = clampPage(state.page, state.size, shown.length);
  const buildReadsFailed = everyBuild && candidates.some((row) => builds.get(row.name)?.kind === 'error');
  const unreadRetryable = buildReadsFailed ? retryable(candidates.map((row) => row.name)).length : 0;
  const buildsPending = everyBuild ? candidates.filter((row) => !builds.has(row.name)).length : 0;

  const orgOptions = useMemo(() => {
    const present = new Set(templates.map((template) => template.org_id).filter((id): id is string => id !== null));
    return [
      { value: 'system', label: 'System (no organization)' },
      ...[...present].map((id) => ({ value: id, label: orgLabel(id) })).sort((a, b) => a.label.localeCompare(b.label)),
    ];
  }, [templates, orgNames]);
  const tagOptions = useMemo(
    () => [...new Set(rows.flatMap((row) => row.tagged.flatMap((entry) => entry.tags)))]
      .sort((a, b) => a.localeCompare(b))
      .map((tag) => ({ value: tag, label: tag })),
    [rows],
  );
  const filtersSet = state.q || state.org || state.release || state.pool || state.build || state.tag;

  const sortable = (key: SortKey) => ({
    key,
    sorter: true,
    sortOrder: state.sort === key ? state.order : null,
    sortDirections: ['ascend', 'descend'] as ('ascend' | 'descend')[],
  });

  const columns: ColumnsType<FilteredRow> = [
    {
      title: 'Name',
      ...sortable('name'),
      width: 196,
      fixed: 'left',
      render: (_, row) => (
        <Space orientation="vertical" size={0} style={{ width: '100%' }}>
          <Link href={templateHref(row.name)} style={{ fontWeight: 600, overflowWrap: 'anywhere', wordBreak: 'break-word' }}>
            {row.name}
          </Link>
          {row.matched.slice(0, 2).map((match) => (
            <Link key={match.release.id} href={templateHref(row.name, 'releases', match.release.id)} style={{ fontSize: 'var(--type-caption)' }}>
              {match.reason === 'tag' ? 'tag' : match.reason === 'id' ? 'release' : 'hash'} match: {shortHash(match.release.content_hash)}
            </Link>
          ))}
          {row.template.desired_state !== 'present' ? (
            <StatusPill tone="warning">{row.template.desired_state}</StatusPill>
          ) : null}
        </Space>
      ),
    },
    {
      title: 'Organization',
      ...sortable('org'),
      width: 112,
      render: (_, row) => (row.orgId === null ? <Text type="secondary">System</Text> : (
        <Tooltip title={row.orgId}>
          <span style={{ overflowWrap: 'anywhere', wordBreak: 'break-word' }}>{orgLabel(row.orgId)}</span>
        </Tooltip>
      )),
    },
    {
      title: 'Current release',
      ...sortable('release'),
      width: 190,
      onCell: () => ({ style: { overflow: 'hidden' } }),
      render: (_, row) => {
        if (row.published === null) {
          return releasesReadError
            ? <Tooltip title={releasesReadError}><Text type="warning">not read</Text></Tooltip>
            : <Text type="secondary">...</Text>;
        }
        if (!row.newest) {
          return (
            <Tooltip title="This template has no currently published releases.">
              <span style={{ display: 'inline-flex' }}><StatusPill tone="neutral">no release</StatusPill></span>
            </Tooltip>
          );
        }
        if (!row.current) {
          return (
            <Space size={4} wrap>
              <Tooltip title={`No release holds ${LATEST_TAG}, so creating a sandbox by the template's name fails.`}>
                <span style={{ display: 'inline-flex' }}><StatusPill tone="warning">no {LATEST_TAG}</StatusPill></span>
              </Tooltip>
              <Tooltip title={row.newest.content_hash}>
                <Text type="secondary" style={{ fontSize: 'var(--type-caption)', whiteSpace: 'nowrap' }}>
                  newest <code>{shortHash(row.newest.content_hash)}</code>
                </Text>
              </Tooltip>
              {row.tagged.length > 0 ? (
                <Link href={templateHref(row.name, 'releases')} style={{ fontSize: 'var(--type-caption)', whiteSpace: 'nowrap' }}>
                  {row.tagged.length} tagged
                </Link>
              ) : null}
            </Space>
          );
        }
        const currentTags = row.tagged.find((entry) => entry.release.id === row.current!.id)?.tags ?? [];
        const others = row.tagged.filter((entry) => entry.release.id !== row.current!.id);
        return (
          <Space size={4} wrap style={{ maxWidth: '100%' }}>
            {currentTags.slice(0, 3).map((tag) => (
              <Tooltip key={tag} title={tag}>
                <span style={{ display: 'inline-flex', maxWidth: 164 }}>
                  <StatusPill tone={tag === LATEST_TAG ? 'positive' : 'info'}>
                    <span
                      style={{
                        display: 'inline-block',
                        maxWidth: 144,
                        overflow: 'hidden',
                        textOverflow: 'ellipsis',
                        whiteSpace: 'nowrap',
                        verticalAlign: 'bottom',
                      }}
                    >
                      {tag}
                    </span>
                  </StatusPill>
                </span>
              </Tooltip>
            ))}
            {currentTags.length > 3 ? (
              <Text type="secondary" className="space-tabular" style={{ fontSize: 'var(--type-caption)' }}>+{currentTags.length - 3}</Text>
            ) : null}
            <Tooltip title={row.current.content_hash}>
              <code style={{ fontSize: 'var(--type-caption)' }}>{shortHash(row.current.content_hash)}</code>
            </Tooltip>
            {others.length > 0 ? (
              <Tooltip
                title={(
                  <Space orientation="vertical" size={0}>
                    {others.map((entry) => <span key={entry.release.id}>{entry.tags.join(', ')}: {shortHash(entry.release.content_hash)}</span>)}
                  </Space>
                )}
              >
                <Link href={templateHref(row.name, 'releases')} className="space-tabular" style={{ fontSize: 'var(--type-caption)', whiteSpace: 'nowrap' }}>
                  +{others.length} tagged
                </Link>
              </Tooltip>
            ) : null}
          </Space>
        );
      },
    },
    {
      title: 'Latest build',
      ...sortable('build'),
      width: 156,
      render: (_, row) => <LatestBuildCell latest={builds.get(row.name)} now={Date.now()} />,
    },
    {
      title: 'Pool',
      ...sortable('pool'),
      width: 88,
      render: (_, row) => {
        const { pool } = row;
        if (!pool.active) {
          return pool.disabled > 0
            ? <Text type="secondary" className="space-tabular">{pool.disabled} disabled</Text>
            : <Text type="secondary">No pool</Text>;
        }
        return (
          <Space size={4} wrap={false}>
            <Tooltip title={`ready ${pool.ready} / target ${pool.target} across enabled release pools`}>
              <span style={{ display: 'inline-flex' }}>
                <StatusPill tone={pool.target > 0 && pool.ready < pool.target ? 'warning' : 'positive'}>
                  <span className="space-tabular">{`${pool.ready}/${pool.target}`}</span>
                </StatusPill>
              </span>
            </Tooltip>
            {pool.policies > 0 ? (
              <Tooltip title={`${pool.policies} enabled rolling polic${pool.policies === 1 ? 'y' : 'ies'}`}>
                <span style={{ display: 'inline-flex', color: 'var(--fg-secondary)' }} aria-label="Rolling policy">
                  <IconRefresh size={14} stroke={1.75} />
                </span>
              </Tooltip>
            ) : null}
          </Space>
        );
      },
    },
    {
      title: 'Network',
      width: 102,
      render: (_, row) => {
        const label = compactNetworkPolicyLabel(row.template.network_policy);
        return (
          <NetworkPolicyGenerationTag
            desired={row.template.network_policy_generation}
            applied={row.template.network_policy_status?.observed_generation}
            policyLabel={label}
            desiredSource="template"
            observedSource={row.template.network_policy_status?.observed_source}
          />
        );
      },
    },
    {
      title: 'Snap',
      width: 52,
      align: 'center',
      render: (_, row) => (
        <Tooltip title={row.template.has_base_snapshot ? 'Base snapshot observed' : 'No base snapshot observed'}>
          <span style={{ display: 'inline-flex', alignItems: 'center', justifyContent: 'center' }}>
            {row.template.has_base_snapshot ? (
              <IconCircleCheck size={15} stroke={1.75} style={{ color: 'var(--positive-fg)' }} aria-label="Base snapshot observed" />
            ) : (
              <IconClock size={15} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} aria-label="No base snapshot observed" />
            )}
          </span>
        </Tooltip>
      ),
    },
    {
      title: 'Nodes',
      ...sortable('nodes'),
      width: 72,
      align: 'right',
      render: (_, row) => {
        if (row.nodeCount === null) {
          return (
            <Tooltip title={row.current ? (inventoryError ? `Could not load node inventory: ${inventoryError}` : 'The node inventory has not loaded') : `No release holds ${LATEST_TAG}`}>
              <Text type="secondary">-</Text>
            </Tooltip>
          );
        }
        return (
          <Tooltip title={`Reachable nodes holding ${row.name}@${shortHash(row.current?.content_hash)}`}>
            <Link href={templateHref(row.name, 'nodes')} className="space-tabular">{row.nodeCount}</Link>
          </Tooltip>
        );
      },
    },
    {
      title: 'Actions',
      fixed: 'right',
      width: 124,
      render: (_, row) => (
        <Space size={2}>
          {SYSTEM_TEMPLATES.has(row.name) && data.canAdminTemplates ? (
            <Tooltip title="Rebuild seed and code-runtime from this API release's recipe">
              <Button type="text" size="small" onClick={onRebuild}>
                Rebuild
              </Button>
            </Tooltip>
          ) : null}
          <ConfirmAction
            title={`Delete template ${row.name}?`}
            okText="Delete"
            okType="danger"
            onConfirm={() => handleDelete(row.name)}
          >
            <Button
              type="text"
              size="small"
              danger
              icon={<IconTrash size={15} stroke={1.75} />}
              loading={templateOperationRunning(`delete-template:${row.name}`)}
              aria-label={`Delete template ${row.name}`}
            />
          </ConfirmAction>
        </Space>
      ),
    },
  ];

  return (
    <Space orientation="vertical" size={12} style={{ width: '100%' }}>
      <div className="space-filter-bar" style={{ marginBottom: 0 }}>
        <Input
          allowClear
          value={state.q}
          onChange={(event) => change({ q: event.target.value })}
          prefix={<IconSearch size={15} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} />}
          placeholder="Search name, hash prefix, release ID or tag"
          aria-label="Search templates"
          style={{ width: 290, maxWidth: '100%' }}
        />
        <Select
          allowClear
          showSearch
          optionFilterProp="label"
          placeholder="Organization"
          aria-label="Organization filter"
          value={state.org ?? undefined}
          onChange={(value) => change({ org: value ?? null })}
          options={orgOptions}
          style={{ width: 170 }}
        />
        <Select
          allowClear
          placeholder="Release"
          aria-label="Release filter"
          value={state.release ?? undefined}
          onChange={(value) => change({ release: value ?? null })}
          options={[{ value: 'published', label: 'Has a release' }, { value: 'unpublished', label: 'No release' }]}
          style={{ width: 130 }}
        />
        <Select
          allowClear
          placeholder="Warm pool"
          aria-label="Warm pool filter"
          value={state.pool ?? undefined}
          onChange={(value) => change({ pool: value ?? null })}
          options={[{ value: 'with', label: 'Has a warm pool' }, { value: 'without', label: 'No warm pool' }]}
          style={{ width: 140 }}
        />
        <Tooltip title={buildsUnsupported ? "This API release does not list a template's builds." : undefined}>
          <Select
            allowClear
            placeholder="Latest build"
            aria-label="Latest build filter"
            disabled={buildsUnsupported && !state.build}
            value={state.build ?? undefined}
            onChange={(value) => change({ build: value ?? null })}
            options={BUILD_BUCKETS.map((bucket) => ({ value: bucket, label: bucket === 'running' ? 'running or queued' : bucket }))}
            style={{ width: 150 }}
          />
        </Tooltip>
        <Select
          allowClear
          showSearch
          placeholder="Tag"
          aria-label="Tag filter"
          value={state.tag ?? undefined}
          onChange={(value) => change({ tag: value ?? null })}
          options={tagOptions}
          style={{ width: 120 }}
        />
        {filtersSet ? (
          <Button size="small" onClick={() => onChange({ ...DEFAULT_LIST_STATE, sort: state.sort, order: state.order, size: state.size })}>
            Clear
          </Button>
        ) : null}
      </div>

      {matches.length > 0 ? (
        <Alert
          type="info"
          showIcon
          title={`${matches.length} release${matches.length === 1 ? '' : 's'} match${matches.length === 1 ? 'es' : ''} "${state.q.trim()}"`}
          description={(
            <Space orientation="vertical" size={0}>
              {matches.slice(0, RELEASE_MATCHES_SHOWN).map(({ release, reason }) => (
                <Link key={release.id} href={templateHref(release.template_name, 'releases', release.id)}>
                  {release.template_name}@{shortHash(release.content_hash)}
                  <Text type="secondary">{' '}({reason === 'tag' ? 'tag' : reason === 'id' ? 'release ID' : 'content hash'})</Text>
                </Link>
              ))}
              {matches.length > RELEASE_MATCHES_SHOWN ? (
                <Text type="secondary">and {matches.length - RELEASE_MATCHES_SHOWN} more; their templates are in the table below.</Text>
              ) : null}
            </Space>
          )}
        />
      ) : null}
      {templatesReadError ? <ReadErrorAlert what="the templates" error={templatesReadError} data={data} /> : null}
      {releasesReadError ? <ReadErrorAlert what="the releases" error={releasesReadError} data={data} /> : null}
      {filtered.unreadBuilds > 0 ? (
        <Space size={8}>
          <Text type="warning">
            {filtered.unreadBuilds} template{filtered.unreadBuilds === 1 ? '' : 's'} left out: the latest build could not be read.
          </Text>
          {buildReadsFailed ? (
            <Tooltip title={unreadRetryable > 0 ? undefined : "Each template's latest build is read again at most once a minute."}>
              <Button size="small" disabled={unreadRetryable === 0} onClick={() => retry(candidates.map((row) => row.name))}>
                Retry
              </Button>
            </Tooltip>
          ) : null}
        </Space>
      ) : null}
      {buildsPending > 0 ? (
        <Text type="secondary" className="space-tabular">
          Reading the latest build of {buildsPending} more template{buildsPending === 1 ? '' : 's'}...
        </Text>
      ) : null}
      <SectionPanel noPadding>
        <div className="space-desktop-only">
          <Table<FilteredRow>
            className="compact-table"
            columns={columns}
            dataSource={shown}
            rowKey="name"
            loading={loadingTemplates}
            size="small"
            tableLayout="fixed"
            scroll={{ x: 1092 }}
          pagination={{
            current: page,
            pageSize: state.size,
            total: shown.length,
            showSizeChanger: true,
            pageSizeOptions: PAGE_SIZES.map(String),
            showTotal: (total, range) => `${range[0]}-${range[1]} of ${total} templates${total !== templates.length ? ` (${templates.length} in all)` : ''}`,
          }}
          onChange={(pagination, _filters, sorter, extra) => {
            if (extra.action === 'sort') {
              const sort = sorter as SorterResult<FilteredRow>;
              const key = (sort.columnKey as SortKey | undefined) ?? DEFAULT_LIST_STATE.sort;
              change({ sort: sort.order ? key : DEFAULT_LIST_STATE.sort, order: sort.order ?? DEFAULT_LIST_STATE.order });
              return;
            }
            change({ page: pagination.current ?? 1, size: pagination.pageSize ?? state.size });
          }}
          locale={{
            emptyText: listEmptyText({
              readFailed: Boolean(templatesReadError),
              filtersSet: Boolean(filtersSet),
              pendingBuilds: filtered.pendingBuilds,
              unreadBuilds: filtered.unreadBuilds,
            }),
          }}
        />
      </div>
      <div className="space-mobile-only">
        {loadingTemplates && shown.length === 0 ? (
          <div style={{ padding: 28, textAlign: 'center' }}><Spin /></div>
        ) : shown.length === 0 ? (
          <div className="space-table-empty">
            {listEmptyText({
              readFailed: Boolean(templatesReadError),
              filtersSet: Boolean(filtersSet),
              pendingBuilds: filtered.pendingBuilds,
              unreadBuilds: filtered.unreadBuilds,
            }) ?? 'No templates'}
          </div>
        ) : (
          <>
            <div className="space-mobile-list">
              {pageOf(shown).map((row) => {
                const currentTags = row.current
                  ? (row.tagged.find((entry) => entry.release.id === row.current!.id)?.tags ?? [])
                  : [];
                return (
                  <div key={row.name} className="space-mobile-row">
                    <div className="space-mobile-row-head">
                      <div style={{ minWidth: 0, flex: 1 }}>
                        <Link
                          href={templateHref(row.name)}
                          style={{ fontWeight: 600, fontSize: 'var(--type-body)', overflowWrap: 'anywhere', wordBreak: 'break-word' }}
                        >
                          {row.name}
                        </Link>
                        <div style={{ fontSize: 'var(--type-caption)', color: 'var(--fg-secondary)', marginTop: 2 }}>
                          {orgLabel(row.orgId)}
                          {row.template.desired_state !== 'present' ? (
                            <span style={{ marginLeft: 6 }}>
                              <StatusPill tone="warning">{row.template.desired_state}</StatusPill>
                            </span>
                          ) : null}
                        </div>
                      </div>
                      <Space size={2} style={{ flexShrink: 0 }}>
                        {SYSTEM_TEMPLATES.has(row.name) && data.canAdminTemplates ? (
                          <Button type="text" size="small" onClick={onRebuild}>
                            Rebuild
                          </Button>
                        ) : null}
                        <ConfirmAction
                          title={`Delete template ${row.name}?`}
                          okText="Delete"
                          okType="danger"
                          onConfirm={() => handleDelete(row.name)}
                        >
                          <Button
                            type="text"
                            size="small"
                            danger
                            icon={<IconTrash size={15} stroke={1.75} />}
                            loading={templateOperationRunning(`delete-template:${row.name}`)}
                            aria-label={`Delete template ${row.name}`}
                          />
                        </ConfirmAction>
                      </Space>
                    </div>
                    <div className="space-mobile-row-meta">
                      {row.published === null ? (
                        releasesReadError
                          ? <Tooltip title={releasesReadError}><Text type="warning" style={{ fontSize: 'var(--type-caption)' }}>not read</Text></Tooltip>
                          : <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>...</Text>
                      ) : row.current ? (
                        <>
                          {currentTags.slice(0, 2).map((tag) => (
                            <StatusPill key={tag} tone={tag === LATEST_TAG ? 'positive' : 'info'}>{tag}</StatusPill>
                          ))}
                          <code className="space-mono" style={{ fontSize: 'var(--type-caption)' }}>{shortHash(row.current.content_hash)}</code>
                        </>
                      ) : row.newest ? (
                        <StatusPill tone="warning">no {LATEST_TAG}</StatusPill>
                      ) : (
                        <StatusPill tone="neutral">no release</StatusPill>
                      )}
                      {row.pool.active ? (
                        <StatusPill tone={row.pool.target > 0 && row.pool.ready < row.pool.target ? 'warning' : 'positive'}>
                          <span className="space-tabular">{`pool ${row.pool.ready}/${row.pool.target}`}</span>
                        </StatusPill>
                      ) : null}
                      {row.nodeCount !== null ? (
                        <Link href={templateHref(row.name, 'nodes')} className="space-tabular" style={{ fontSize: 'var(--type-caption)' }}>
                          {row.nodeCount} {row.nodeCount === 1 ? 'node' : 'nodes'}
                        </Link>
                      ) : null}
                    </div>
                  </div>
                );
              })}
            </div>
            {shown.length > state.size ? (
              <div style={{ display: 'flex', justifyContent: 'center', padding: '12px 0' }}>
                <Pagination
                  simple
                  size="small"
                  current={page}
                  pageSize={state.size}
                  total={shown.length}
                  onChange={(nextPage, nextSize) => change({ page: nextPage, size: nextSize })}
                />
              </div>
            ) : null}
          </>
        )}
      </div>
      </SectionPanel>
    </Space>
  );
}

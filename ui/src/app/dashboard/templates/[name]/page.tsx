import { Suspense, useEffect, useMemo, useState } from 'react';
import { Link, useLocation, useParams, useSearchParams } from 'wouter';
import { Button, Result, Space, Spin, Tooltip, Typography } from 'antd';
import { ConfirmAction } from '@/components/confirm-action';
import { IconArrowLeft, IconRefresh, IconTrash } from '@tabler/icons-react';
import { SectionTabs } from '@/components/section-tabs';
import { PageHeader, StatusPill } from '@/components/ui-primitives';
import { adminApi } from '@/lib/api';
import { LATEST_TAG, shortHash } from '@/lib/template-format';
import { linkableTemplates } from '@/lib/system-template-rebuild';
import { templateListRows } from '@/lib/template-list';
import { firstReadError } from '@/lib/template-reads';
import type { Organization } from '@/lib/types';
import { useTemplatesData } from '../use-templates-data';
import { useTemplateActions } from '../template-actions';
import { ReadErrorAlert } from '../template-cells';
import { TemplateBuildsPanel } from '../template-builds';
import TemplateOverview from '../template-overview';
import TemplatePool from '../template-pool';
import ReleasesTable from '../releases-table';
import NodeAvailabilityTable from '../node-availability-table';
import SpacedVersions from '../spaced-versions';
import SystemTemplateRebuild from '../system-template-rebuild';
import { TEMPLATE_SECTIONS, templateSandboxesHref, type TemplateSection } from '../links';
import { useUrlView } from '../use-url-view';

const { Title } = Typography;
const SYSTEM_TEMPLATES = new Set(['seed', 'code-runtime']);

interface View {
  tab: TemplateSection;
  release: string | null;
  rq: string;
  nq: string;
}

function parseView(params: URLSearchParams): View {
  const raw = params.get('tab');
  return {
    tab: (TEMPLATE_SECTIONS as readonly string[]).includes(raw ?? '') ? (raw as TemplateSection) : 'overview',
    release: params.get('release') || null,
    rq: params.get('rq') ?? '',
    nq: params.get('nq') ?? '',
  };
}

function viewParams(view: View): URLSearchParams {
  const params = new URLSearchParams();
  if (view.tab !== 'overview') params.set('tab', view.tab);
  if (view.release) params.set('release', view.release);
  if (view.rq) params.set('rq', view.rq);
  if (view.nq) params.set('nq', view.nq);
  return params;
}

export default function TemplateDetailRoute() {
  return (
    <Suspense fallback={null}>
      <TemplateDetailPage />
    </Suspense>
  );
}

function TemplateDetailPage() {
  const { name } = useParams<{ name: string }>();
  const [pathname, setLocation] = useLocation();
  const [searchParams] = useSearchParams();
  const [view, update] = useUrlView(searchParams, pathname, parseView, viewParams);
  const { tab } = view;
  const data = useTemplatesData({
    viewKey: `dashboard:templates:${name}`,
    templateName: name,
    inventoryMode: tab === 'releases' ? 'coverage' : tab === 'nodes' ? 'required' : 'off',
  });
  const actions = useTemplateActions(data, {
    onTemplateDeleted: () => {
      if (window.location.pathname === pathname) setLocation('/dashboard/templates');
    },
  });
  const [orgName, setOrgName] = useState<string | null>(null);
  const template = data.templates.find((candidate) => candidate.name === name) ?? null;

  const orgId = template?.org_id ?? null;
  useEffect(() => {
    if (!orgId) return;
    adminApi.get<Organization>(`/v1/orgs/${orgId}`).then((org) => setOrgName(org.name)).catch(() => setOrgName(null));
  }, [orgId]);

  const row = useMemo(() => (template ? templateListRows({
    templates: [template],
    releases: data.templateReleases,
    releasesLoaded: data.releasesLoaded,
    inventory: data.inventory,
    inventoryLoaded: data.inventoryLoaded,
    policies: data.warmPoolPolicies,
    clusterPools: data.supportsClusterPools,
    latestTag: LATEST_TAG,
  })[0] : null), [template, data.templateReleases, data.releasesLoaded, data.inventory, data.inventoryLoaded, data.warmPoolPolicies, data.supportsClusterPools]);

  const back = (
    <Link
      href="/dashboard/templates"
      style={{
        display: 'inline-flex',
        alignItems: 'center',
        gap: 6,
        fontSize: 'var(--type-compact)',
        color: 'var(--fg-secondary)',
        textDecoration: 'none',
      }}
    >
      <IconArrowLeft size={14} stroke={1.75} /> Templates
    </Link>
  );

  if (data.templateMissing) {
    return (
      <Result
        status="404"
        title={`Template ${name} not found`}
        subTitle="It may have been deleted, or the link names another cluster's template."
        extra={back}
      />
    );
  }
  if (!template) {
    const readError = firstReadError([{ loaded: data.templatesLoaded, error: data.templatesError }]);
    if (readError) {
      return (
        <div>
          <div style={{ marginBottom: 10 }}>{back}</div>
          <ReadErrorAlert what={`template ${name}`} error={readError} data={data} style={{ maxWidth: 720 }} />
        </div>
      );
    }
    return <div style={{ padding: 48, textAlign: 'center' }}><Spin /></div>;
  }

  const orgLabel = template.org_id === null ? 'System' : orgName ?? template.org_id;
  const releaseCount = row?.releases.length ?? 0;
  const isSystem = SYSTEM_TEMPLATES.has(template.name);

  const items = [
    {
      key: 'overview',
      label: 'Overview',
      children: (
        <TemplateOverview
          template={template}
          current={row?.current ?? null}
          newest={row?.newest ?? null}
          releaseCount={releaseCount}
          orgLabel={orgLabel}
          data={data}
          actions={actions}
        />
      ),
    },
    {
      key: 'releases',
      label: `Releases${data.releasesLoaded ? ` (${releaseCount})` : ''}`,
      children: (
        <ReleasesTable
          data={data}
          actions={actions}
          templateName={template.name}
          search={view.rq}
          onSearch={(rq) => update({ rq })}
          highlight={view.release}
          onClearHighlight={() => update({ release: null })}
        />
      ),
    },
    {
      key: 'builds',
      label: 'Builds',
      children: (
        <Space orientation="vertical" size={12} style={{ width: '100%' }}>
          {isSystem && data.canAdminTemplates ? (
            <SystemTemplateRebuild
              releases={data.templateReleases}
              releasesLoaded={data.releasesLoaded}
              refreshReleases={() => data.refreshTemplateReleases({ showLoading: false })}
              title={<Title level={5} style={{ margin: 0 }}>System template rebuild</Title>}
              listedTemplates={linkableTemplates({ open: template.name, releases: data.templateReleases, listed: data.templates })}
            />
          ) : null}
          <TemplateBuildsPanel templateName={template.name} open={tab === 'builds'} reloadKey={data.refreshGeneration} />
        </Space>
      ),
    },
    {
      key: 'pool',
      label: 'Warm Pool',
      children: <TemplatePool template={template} current={row?.current ?? null} data={data} actions={actions} />,
    },
    {
      key: 'nodes',
      label: 'Nodes',
      children: (
        <NodeAvailabilityTable
          data={data}
          actions={actions}
          templateName={template.name}
          search={view.nq}
          onSearch={(nq) => update({ nq })}
        />
      ),
    },
    {
      key: 'sandboxes',
      label: 'Sandboxes',
      children: (
        <Space orientation="vertical" size={12} style={{ width: '100%' }}>
          <Link href={templateSandboxesHref(template.name)}>
            <Button type="primary">Open sandboxes</Button>
          </Link>
          {data.canAdminTemplates ? <SpacedVersions data={data} templateName={template.name} /> : null}
        </Space>
      ),
    },
  ];

  return (
    <div className="compact-table">
      <PageHeader
        backHref="/dashboard/templates"
        backLabel="Templates"
        title={template.name}
        meta={(
          <Space size={6} wrap>
            <StatusPill tone="neutral">{orgLabel}</StatusPill>
            {template.desired_state !== 'present' ? (
              <StatusPill tone="warning">{template.desired_state}</StatusPill>
            ) : null}
            {row?.current ? (
              <Tooltip title={row.current.content_hash}>
                <span style={{ display: 'inline-flex' }}>
                  <StatusPill tone="positive">
                    <span style={{ display: 'inline-flex', alignItems: 'center', gap: 5 }}>
                      <span>current</span>
                      <code style={{ fontSize: 'var(--type-caption)' }}>{shortHash(row.current.content_hash)}</code>
                    </span>
                  </StatusPill>
                </span>
              </Tooltip>
            ) : row?.newest ? (
              <Tooltip title={`No release holds ${LATEST_TAG}, so creating a sandbox by the template's name fails.`}>
                <span style={{ display: 'inline-flex' }}>
                  <StatusPill tone="warning">no {LATEST_TAG}</StatusPill>
                </span>
              </Tooltip>
            ) : data.releasesLoaded ? (
              <StatusPill tone="neutral">no release</StatusPill>
            ) : null}
          </Space>
        )}
        actions={(
          <>
            <Tooltip title="Refresh template">
              <Button
                shape="circle"
                icon={<IconRefresh size={16} stroke={1.75} />}
                loading={data.manualRefreshing}
                disabled={data.refreshCooldown}
                onClick={data.handleManualRefresh}
                aria-label="Refresh template"
              />
            </Tooltip>
            <ConfirmAction
              title={`Delete template ${template.name}?`}
              okText="Delete"
              okType="danger"
              onConfirm={() => actions.handleDelete(template.name)}
            >
              <Button
                danger
                icon={<IconTrash size={16} stroke={1.75} />}
                loading={actions.templateOperationRunning(`delete-template:${template.name}`)}
              >
                Delete
              </Button>
            </ConfirmAction>
          </>
        )}
      />

      <SectionTabs activeKey={tab} onChange={(key) => update({ tab: key as TemplateSection }, 'push')} items={items} />

      {actions.modals}
    </div>
  );
}

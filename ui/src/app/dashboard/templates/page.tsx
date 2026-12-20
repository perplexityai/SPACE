import { Suspense, useEffect, useMemo, useState } from 'react';
import { useLocation, useSearchParams } from 'wouter';
import { Button, Tooltip } from 'antd';
import { IconAdjustments, IconFlame, IconLayersSubtract, IconRefresh, IconTag } from '@tabler/icons-react';
import { SectionTabs } from '@/components/section-tabs';
import { MetricCard, PageHeader } from '@/components/ui-primitives';
import { adminApi } from '@/lib/api';
import { useAuth } from '@/lib/auth';
import { listStateParams, parseListState, type TemplateListState } from '@/lib/template-list';
import { isManagingOrgAdmin } from '@/lib/userRoles';
import type { Organization } from '@/lib/types';
import { useTemplatesData } from './use-templates-data';
import { useTemplateActions } from './template-actions';
import TemplatesList from './templates-list';
import ReleasesTable from './releases-table';
import NodeAvailabilityTable from './node-availability-table';
import WarmPoolPoliciesTable from './warm-pool-policies-table';
import SpacedVersions from './spaced-versions';
import SystemTemplates from './system-templates';
import { useUrlView } from './use-url-view';

const TEMPLATES_VIEW_REFRESH_KEY = 'dashboard:templates';

type Tab = 'templates' | 'releases' | 'policies' | 'nodes' | 'spaced' | 'system';
const TABS: readonly Tab[] = ['templates', 'releases', 'policies', 'nodes', 'spaced', 'system'];

interface View {
  tab: Tab;
  list: TemplateListState;
  rq: string;
  nq: string;
}

function parseView(params: URLSearchParams): View {
  const raw = params.get('tab');
  return {
    tab: (TABS as readonly string[]).includes(raw ?? '') ? (raw as Tab) : 'templates',
    list: parseListState(params),
    rq: params.get('rq') ?? '',
    nq: params.get('nq') ?? '',
  };
}

function viewParams(view: View): URLSearchParams {
  const params = listStateParams(view.list);
  if (view.tab !== 'templates') params.set('tab', view.tab);
  if (view.rq) params.set('rq', view.rq);
  if (view.nq) params.set('nq', view.nq);
  return params;
}

export default function TemplatesPageRoute() {
  return (
    <Suspense fallback={null}>
      <TemplatesPage />
    </Suspense>
  );
}

function TemplatesPage() {
  const [searchParams] = useSearchParams();
  const [pathname] = useLocation();
  const [view, update] = useUrlView(searchParams, pathname, parseView, viewParams);
  const { user, cluster, substrate } = useAuth();
  const supportsClusterPools = substrate === 'k8s';
  const canAdminTemplates = isManagingOrgAdmin(user, cluster);
  const activeTabKey: Tab =
    (view.tab === 'policies' && !supportsClusterPools)
    || ((view.tab === 'spaced' || view.tab === 'system') && !canAdminTemplates)
      ? 'templates'
      : view.tab;
  const data = useTemplatesData({
    viewKey: TEMPLATES_VIEW_REFRESH_KEY,
    inventoryMode: activeTabKey === 'releases' ? 'coverage'
      : activeTabKey === 'templates' || activeTabKey === 'nodes' ? 'required' : 'off',
  });
  const actions = useTemplateActions(data);
  const [orgs, setOrgs] = useState<Organization[] | null>(null);

  useEffect(() => {
    adminApi.get<Organization[]>('/v1/orgs').then(setOrgs).catch(() => setOrgs(null));
  }, []);

  const poolSummary = useMemo(() => {
    let readySlots = 0;
    let targetSlots = 0;
    let activePools = 0;
    let degradedPools = 0;
    for (const release of data.templateReleases) {
      for (const pool of release.warm_pools) {
        if (!pool.enabled) continue;
        activePools += 1;
        readySlots += pool.ready_slots;
        targetSlots += pool.target_ready_slots;
        if (pool.target_ready_slots > 0 && pool.ready_slots < pool.target_ready_slots) {
          degradedPools += 1;
        }
      }
    }
    const activePolicies = data.warmPoolPolicies.filter((policy) => policy.enabled).length;
    const totalPolicies = data.warmPoolPolicies.length;
    return {
      readySlots,
      targetSlots,
      activePools,
      degradedPools,
      activePolicies,
      totalPolicies,
    };
  }, [data.templateReleases, data.warmPoolPolicies]);

  const items = [
    {
      key: 'templates',
      label: `Templates${data.templatesLoaded ? ` (${data.templates.length})` : ''}`,
      children: (
        <TemplatesList
          data={data}
          actions={actions}
          state={view.list}
          onChange={(list) => update({ list })}
          orgs={orgs}
          onRebuild={() => update({ tab: 'system' }, 'push')}
        />
      ),
    },
    {
      key: 'releases',
      label: `Releases${data.releasesLoaded ? ` (${data.templateReleases.length})` : ''}`,
      children: <ReleasesTable data={data} actions={actions} search={view.rq} onSearch={(rq) => update({ rq })} />,
    },
    ...(data.supportsClusterPools ? [{
      key: 'policies',
      label: 'Warm Pools',
      children: <WarmPoolPoliciesTable data={data} actions={actions} />,
    }] : []),
    {
      key: 'nodes',
      label: 'Nodes',
      children: <NodeAvailabilityTable data={data} actions={actions} search={view.nq} onSearch={(nq) => update({ nq })} />,
    },
    ...(data.canAdminTemplates ? [{
      key: 'spaced',
      label: 'spaced versions',
      children: <SpacedVersions data={data} />,
    }, {
      key: 'system',
      label: 'System Templates',
      children: <SystemTemplates data={data} actions={actions} />,
    }] : []),
  ];

  return (
    <div className="compact-table">
      <PageHeader
        title="Templates & Pools"
        subtitle="Manage base templates, pinned releases, rolling warm-pool policies, and node cache availability"
        actions={(
          <Tooltip title="Refresh templates">
            <Button
              shape="circle"
              icon={<IconRefresh size={16} stroke={1.75} />}
              loading={data.manualRefreshing}
              disabled={data.refreshCooldown}
              onClick={data.handleManualRefresh}
              aria-label="Refresh templates"
            />
          </Tooltip>
        )}
      />

      <div className="space-metric-strip">
        <MetricCard
          label="Templates"
          value={data.templatesLoaded ? data.templates.length : '-'}
          meta="Catalog base templates"
          icon={<IconLayersSubtract size={16} stroke={1.75} />}
          onClick={() => update({ tab: 'templates' }, 'push')}
        />
        <MetricCard
          label="Releases"
          value={data.releasesLoaded ? data.templateReleases.length : '-'}
          meta="Published across catalog"
          icon={<IconTag size={16} stroke={1.75} />}
          onClick={() => update({ tab: 'releases' }, 'push')}
        />
        {data.supportsClusterPools && <MetricCard
          label="Warm pool slots"
          value={data.releasesLoaded ? `${poolSummary.readySlots} / ${poolSummary.targetSlots}` : '-'}
          tone={
            poolSummary.degradedPools > 0
                ? 'warning'
                : poolSummary.readySlots > 0
                  ? 'positive'
                  : 'neutral'
          }
          meta={`${poolSummary.activePools} active pools · ${poolSummary.degradedPools} below target`}
          icon={<IconFlame size={16} stroke={1.75} />}
          onClick={() => update({ tab: 'policies' }, 'push')}
        />}
        {data.supportsClusterPools && <MetricCard
          label="Warm pool policies"
          value={data.warmPoolPoliciesLoaded && !data.warmPoolPoliciesError ? poolSummary.activePolicies : '-'}
          tone={data.warmPoolPoliciesError ? 'warning' : 'neutral'}
          meta={
            data.warmPoolPoliciesError
                ? 'Could not load warm pool policies'
                : data.warmPoolPoliciesLoaded
                  ? `${poolSummary.totalPolicies} total rolling policies`
                  : 'Loading policies...'
          }
          icon={<IconAdjustments size={16} stroke={1.75} />}
          onClick={() => update({ tab: 'policies' }, 'push')}
        />}
      </div>

      <SectionTabs
        activeKey={activeTabKey}
        onChange={(key) => update({ tab: key as Tab }, 'push')}
        items={items}
      />

      {actions.modals}
    </div>
  );
}

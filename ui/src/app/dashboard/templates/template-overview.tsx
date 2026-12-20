import { Button, Descriptions, Space, Switch, Tooltip, Typography, theme } from 'antd';
import { IconCircleCheckFilled, IconClock } from '@tabler/icons-react';
import { SectionPanel, StatusPill } from '@/components/ui-primitives';
import { compactNetworkPolicyLabel } from '@/components/network-policy-designer';
import NetworkPolicyGenerationTag from '@/components/network-policy-generation-tag';
import { disabledAutoLifecycle, summarizeAutoLifecycle } from '@/components/auto-lifecycle';
import { LATEST_TAG, shortHash } from '@/lib/template-format';
import { Link } from 'wouter';
import { visibleTemplateTags } from '@/lib/template-list';
import type { Template, TemplateRelease } from '@/lib/types';
import { templateHref } from './links';
import { formatShortDateTime, renderDiskCell } from './template-cells';
import type { TemplateActions } from './template-actions';
import type { TemplatesData } from './use-templates-data';

const { Text } = Typography;

function hasAutoLifecyclePolicy(policy: Template['default_auto_lifecycle']) {
  return JSON.stringify(policy ?? disabledAutoLifecycle()) !== JSON.stringify(disabledAutoLifecycle());
}

function baseSnapshotTooltip(template: Template, desired: boolean) {
  return (
    <Space orientation="vertical" size={0}>
      <span>Desired: {desired ? 'enabled' : 'disabled'}</span>
      <span>Observed: {template.has_base_snapshot ? 'ready' : 'not ready'}</span>
    </Space>
  );
}

interface Props {
  template: Template;
  // The release new sandboxes get by name (the `latest` holder), the newest
  // release, and how many releases it has.
  current: TemplateRelease | null;
  newest: TemplateRelease | null;
  releaseCount: number;
  orgLabel: string;
  data: TemplatesData;
  actions: TemplateActions;
}

// A template's settings: what its builder reports, its default auto
// lifecycle, network policy and base snapshot policy.
export default function TemplateOverview({ template, current, newest, releaseCount, orgLabel, data, actions }: Props) {
  const { token } = theme.useToken();
  const policy = data.baseSnapshotPolicies[template.name];
  const desired = policy?.ensure_base_snapshot ?? false;
  const customLifecycle = hasAutoLifecyclePolicy(template.default_auto_lifecycle);
  const networkLabel = compactNetworkPolicyLabel(template.network_policy);
  // Until the releases are read, nothing is said about them; a failed first
  // read says so.
  const releases = data.releasesLoaded ? 'loaded' : data.releasesError ? 'error' : 'loading';
  const published = releaseCount > 0;
  const releasesLink = (
    <Link href={templateHref(template.name, 'releases')}>{releaseCount} release{releaseCount === 1 ? '' : 's'}</Link>
  );
  const releasesNotRead = (
    <Tooltip title={data.releasesError ?? undefined}><Text type="warning">releases not read</Text></Tooltip>
  );

  return (
    <Space orientation="vertical" size={16} style={{ width: '100%' }}>
      <SectionPanel title="Template details">
        <Descriptions size="small" layout="vertical" colon={false} column={{ xs: 1, sm: 2, md: 2, lg: 2, xl: 2, xxl: 2 }}>
          <Descriptions.Item label="Organization">{orgLabel}</Descriptions.Item>
          <Descriptions.Item label="State">{template.desired_state}</Descriptions.Item>
          <Descriptions.Item label="Description" span="filled">
            {template.description || <Text type="secondary">—</Text>}
          </Descriptions.Item>
          <Descriptions.Item label="Current release" span="filled">
            {releases === 'loading' ? <Text type="secondary">…</Text> : null}
            {releases === 'error' ? releasesNotRead : null}
            {releases === 'loaded' && current ? (
              <Space size={4} wrap>
                <Tooltip title={current.content_hash}><code>{shortHash(current.content_hash)}</code></Tooltip>
                {visibleTemplateTags(current.tags, current.content_hash).map((tag) => (
                  <StatusPill key={tag} tone={tag === LATEST_TAG ? 'positive' : 'info'}>{tag}</StatusPill>
                ))}
                <Text type="secondary">created {formatShortDateTime(current.created_at)};</Text>
                {releasesLink}
              </Space>
            ) : null}
            {releases === 'loaded' && !current && newest ? (
              <Space size={4} wrap>
                <StatusPill tone="warning">no {LATEST_TAG}</StatusPill>
                <Text type="secondary">
                  No release holds {LATEST_TAG}, so creating a sandbox by this template&apos;s name fails. The newest is
                </Text>
                <Tooltip title={newest.content_hash}><code>{shortHash(newest.content_hash)}</code></Tooltip>
                <Text type="secondary">({formatShortDateTime(newest.created_at)});</Text>
                {releasesLink}
              </Space>
            ) : null}
            {releases === 'loaded' && !newest ? <Text type="secondary">No currently published releases</Text> : null}
          </Descriptions.Item>
          <Descriptions.Item label="Builder hash">
            {template.content_hash ? (
              <Tooltip title={template.content_hash}><code>{shortHash(template.content_hash)}</code></Tooltip>
            ) : releases === 'loading' ? <Text type="secondary">…</Text> : releases === 'error' ? releasesNotRead : (
              <Tooltip title={published ? 'Published; no builder node reports a build hash for it.' : 'This template has no currently published releases.'}>
                <Text type="secondary">{published ? '—' : 'no release'}</Text>
              </Tooltip>
            )}
          </Descriptions.Item>
          <Descriptions.Item label="Built">{template.built_at ? formatShortDateTime(template.built_at) : '—'}</Descriptions.Item>
          <Descriptions.Item label="Execution">
            {template.runtime || '—'}{template.runtime && template.runtime_version ? ` ${template.runtime_version}` : ''}
            {template.arch ? ` / ${template.arch}` : ''}
          </Descriptions.Item>
          <Descriptions.Item label="Shape">
            {template.vcpu ? `${template.vcpu}c` : '—'} / {template.memory_mib ? `${template.memory_mib} MiB` : '—'}
          </Descriptions.Item>
          <Descriptions.Item label="Disk">{renderDiskCell(template)}</Descriptions.Item>
          <Descriptions.Item label="Created">{template.created_at ? formatShortDateTime(template.created_at) : '—'}</Descriptions.Item>
        </Descriptions>
      </SectionPanel>
      <SectionPanel title="Sandbox defaults">
        <Descriptions size="small" layout="vertical" colon={false} column={1}>
          <Descriptions.Item label="Default auto lifecycle">
            <Space size={4} wrap>
              <Tooltip title={summarizeAutoLifecycle(template.default_auto_lifecycle)}>
                <span style={{ display: 'inline-flex' }}>
                  <StatusPill tone={customLifecycle ? 'info' : 'neutral'}>
                    {customLifecycle ? 'custom' : 'disabled'}
                  </StatusPill>
                </span>
              </Tooltip>
              <Text type="secondary">{summarizeAutoLifecycle(template.default_auto_lifecycle)}</Text>
              <Button type="text" size="small" onClick={() => actions.openTemplateLifecycleModal(template)}>
                Edit
              </Button>
            </Space>
          </Descriptions.Item>
          <Descriptions.Item label="Network">
            <Space size={4} wrap>
              <StatusPill tone={networkLabel === 'open' ? 'positive' : 'neutral'}>{networkLabel}</StatusPill>
              <NetworkPolicyGenerationTag
                desired={template.network_policy_generation}
                applied={template.network_policy_status?.observed_generation}
                policyLabel={networkLabel}
                desiredSource="template"
                observedSource={template.network_policy_status?.observed_source}
              />
              <Button type="text" size="small" onClick={() => actions.editTemplateNetwork(template)}>
                Edit
              </Button>
            </Space>
          </Descriptions.Item>
          <Descriptions.Item label="Base snapshot">
            <Space size={8} wrap>
              <Tooltip title={baseSnapshotTooltip(template, desired)}>
                <Switch
                  size="small"
                  checked={desired}
                  loading={actions.buildingSnapshot === template.name}
                  onChange={(checked) => actions.handleToggleBaseSnapshot(template, checked)}
                  aria-label="Ensure a base snapshot"
                />
              </Tooltip>
              <Text type="secondary">Ensure a base snapshot</Text>
              {template.has_base_snapshot ? (
                <Space size={4}><IconCircleCheckFilled size={14} style={{ color: token.colorSuccess }} /> observed</Space>
              ) : (
                <Space size={4}><IconClock size={14} stroke={1.75} style={{ color: token.colorTextTertiary }} /> not observed</Space>
              )}
            </Space>
          </Descriptions.Item>
        </Descriptions>
      </SectionPanel>
    </Space>
  );
}

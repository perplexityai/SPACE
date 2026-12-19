// The top of the sandbox page: what needs attention, and a summary of the
// sandbox's state, where it runs, what it is and whose it is. The rules are
// `@/lib/sandbox-summary`; this file only lays them out, from the console's
// primitives and tokens.

import type { CSSProperties, MouseEvent, ReactNode } from 'react';
import { Link } from 'wouter';
import { Descriptions, Space, Tooltip, Typography } from 'antd';
import { IconAlertTriangle, IconArrowRight, IconCircleX, IconInfoCircle } from '@tabler/icons-react';

import type { AdminOperationRecord } from '@/lib/public-api';
import { formatBytes, formatDurationMs } from '@/lib/sandbox-debug';
import {
  activityTimes,
  attention,
  attentionTitle,
  describeState,
  stateSentence,
  type AttentionItem,
  type AttentionTarget,
  type SummaryInput,
} from '@/lib/sandbox-summary';
import type { Sandbox } from '@/lib/types';
import { SectionPanel } from '@/components/ui-primitives';
import { OrgLink, UserLink, type DebugView } from './sandbox-insight';

const { Text } = Typography;

// The element IDs of the page's sections, which attention lines link to. The
// Quarantine card keeps the ID the page gave it before these links.
export const SECTION_IDS: Record<AttentionTarget, string> = {
  state: 'sandbox-state',
  operations: 'sandbox-operations',
  timeline: 'sandbox-timeline',
  quarantine: 'quarantine-section',
  pods: 'sandbox-pods',
  snapshots: 'sandbox-snapshots',
  resources: 'sandbox-resources',
  'network-policy': 'sandbox-network-policy',
};

// A linked section scrolls to just below the sticky top bar. It draws no
// focus ring: it is not a tab stop and takes focus only when a link opens it.
export const SECTION_STYLE: CSSProperties = { scrollMarginTop: 'calc(var(--header-height) + 16px)', outline: 'none' };

const TARGET_LABELS: Record<AttentionTarget, string> = {
  state: 'State',
  operations: 'Operations',
  timeline: 'Timeline',
  quarantine: 'Quarantine',
  pods: 'Pods',
  snapshots: 'Snapshot list',
  resources: 'Ports',
  'network-policy': 'Network policy',
};

interface SummaryReads {
  // The last row read that succeeded, and the newest read's error when it
  // failed after that.
  sandbox: Sandbox;
  rowError: string | null;
  debugView: DebugView;
  operations: AdminOperationRecord[];
  operationsLoaded: boolean;
  operationsError: string | null;
}

const summaryInput = (reads: SummaryReads): SummaryInput => ({
  row: reads.sandbox,
  rowError: reads.rowError,
  debug: reads.debugView.debug,
  debugError: reads.debugView.error,
  operations: reads.operations,
  operationsLoaded: reads.operationsLoaded,
  operationsError: reads.operationsError,
});

// "3m ago", or "in 12m" for a time that may lie ahead, with the fact's own
// local time in a tooltip. The page's clock moves with its reads, so a past
// fact stamped after it reads "0s ago". Nothing for a time that is not one.
function Relative({ atMs, nowMs, prefix, ahead = false }: { atMs: number | null; nowMs: number; prefix?: string; ahead?: boolean }) {
  if (atMs === null || !Number.isFinite(atMs)) return null;
  const future = ahead && atMs > nowMs;
  const age = formatDurationMs(future ? atMs - nowMs : nowMs - atMs);
  return (
    <Tooltip title={new Date(atMs).toLocaleString()}>
      <span className="space-tabular">{prefix ? `${prefix} ` : ''}{future ? `in ${age}` : `${age} ago`}</span>
    </Tooltip>
  );
}

const LEVELS = {
  error: { Icon: IconCircleX, color: 'var(--negative-fg)', border: 'var(--negative-border)' },
  warning: { Icon: IconAlertTriangle, color: 'var(--warning-fg)', border: 'var(--warning-border)' },
  info: { Icon: IconInfoCircle, color: 'var(--info-fg)', border: 'var(--border-base)' },
};

// One line per fact, most severe first, each linking to the section with its
// detail: `onOpen` opens the tab that holds it and scrolls to it, and the
// link's address (`addressOf`) names both, for a new browser tab. Nothing
// renders for a sandbox with nothing to report. The panel's border takes the
// colour of its most severe line.
export function SandboxAttention({ reads, nowMs, addressOf, onOpen }: {
  reads: SummaryReads;
  nowMs: number;
  addressOf: (target: AttentionTarget) => string;
  onOpen: (target: AttentionTarget) => void;
}) {
  const items = attention(summaryInput(reads));
  if (!items.length) return null;
  const title = attentionTitle(items);
  const open = (target: AttentionTarget) => (event: MouseEvent<HTMLAnchorElement>) => {
    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    onOpen(target);
  };
  return (
    <div aria-label={title} role="region">
      <SectionPanel title={title} style={{ borderColor: LEVELS[items[0].level].border }}>
        <ul style={{ listStyle: 'none', margin: '-6px 0', padding: 0 }}>
          {items.map((item: AttentionItem, index) => {
            const { Icon, color } = LEVELS[item.level];
            return (
              <li
                key={`${item.kind}-${index}`}
                data-attention={item.kind}
                style={{
                  display: 'grid',
                  gridTemplateColumns: '16px minmax(0, 1fr) auto',
                  gap: 10,
                  paddingBlock: 6,
                  overflowWrap: 'anywhere',
                  borderTop: index ? '1px solid var(--border-soft)' : undefined,
                }}
              >
                <Icon size={16} stroke={1.75} style={{ color, marginTop: 3 }} aria-label={item.level} />
                <div style={{ minWidth: 0 }}>
                  <Text strong={item.level !== 'info'}>{item.title}</Text>
                  {item.atMs !== null ? <Text type="secondary"> · <Relative atMs={item.atMs} nowMs={nowMs} /></Text> : null}
                  {item.next ? (
                    <Text>
                      {' · next: '}{item.next.action}
                      {item.next.afterMs !== null ? <>, <Relative atMs={item.next.afterMs} nowMs={nowMs} ahead /></> : null}
                    </Text>
                  ) : null}
                  {item.detail ? <div><Text type="secondary" style={{ fontSize: 12.5 }}>{item.detail}</Text></div> : null}
                </div>
                {item.target ? (
                  <a
                    href={addressOf(item.target)}
                    onClick={open(item.target)}
                    className="space-panel-link"
                    style={{ whiteSpace: 'nowrap' }}
                  >
                    {TARGET_LABELS[item.target]}
                    <IconArrowRight size={13} stroke={1.75} aria-hidden="true" />
                  </a>
                ) : <span />}
              </li>
            );
          })}
        </ul>
      </SectionPanel>
    </div>
  );
}

function nodeLink(id: string | null | undefined, label: string) {
  const name = <span style={{ overflowWrap: 'anywhere' }}>{label}</span>;
  return id ? <Link href={`/dashboard/nodes/${id}`}>{name}</Link> : name;
}

// Role and address, on one line under a node's name.
const nodeFacts = (...facts: (string | null | undefined)[]) => {
  const shown = facts.filter(Boolean);
  return shown.length ? <Text type="secondary" style={{ fontSize: 12.5 }}>{shown.join(' · ')}</Text> : null;
};

const notRead = (pending: boolean) => <Text type="secondary">{pending ? 'loading' : 'not known'}</Text>;

function Group({ title, extra, lead, children }: { title: string; extra?: ReactNode; lead?: ReactNode; children: ReactNode }) {
  return (
    <section aria-label={title} style={{ minWidth: 0, overflow: 'hidden' }}>
      <div style={{ display: 'flex', gap: 8, alignItems: 'baseline', justifyContent: 'space-between', flexWrap: 'wrap', marginBottom: 6 }}>
        <span style={{ fontSize: 13, fontWeight: 'var(--fw-semibold)', color: 'var(--fg-primary)' }}>{title}</span>
        {extra}
      </div>
      {lead ? <div style={{ marginBottom: 8 }}>{lead}</div> : null}
      <Descriptions
        size="small"
        column={1}
        styles={{ content: { minWidth: 0, overflow: 'hidden' } }}
      >
        {children}
      </Descriptions>
    </section>
  );
}

// The sandbox at a glance, in four groups side by side. Every value comes from
// the row, the debug view or the operations; a field the API does not send
// is left out, and a debug fact that could not be read says so.
export function SandboxSummary({ reads, nowMs, fields }: {
  reads: SummaryReads;
  nowMs: number;
  // The page's own renderings of the template with its content hash, the
  // release tags, the spaced version and an image hash that differs from the
  // content hash; null to leave a field out.
  fields: { template: ReactNode; releaseTags: ReactNode | null; spaced: ReactNode | null; imageHash: ReactNode | null };
}) {
  const { sandbox, debugView } = reads;
  const state = describeState(summaryInput(reads));
  const { facts, node, targetNode, reportedBy } = state;
  const pending = !debugView.debug && !debugView.error;
  const resourcesUnread = facts.unread.some((u) => u.section === 'resources');
  const nodeOnlyRow = state.agreement === 'node-only';
  const when = (atMs: number | null, prefix?: string, ahead = false) =>
    atMs === null ? null : <Relative atMs={atMs} nowMs={nowMs} prefix={prefix} ahead={ahead} />;
  const activePod = facts.pods?.find((pod) => pod.active) ?? null;
  const resources = facts.resources;
  const observed = facts.observed;
  // What the sandbox asked for; a size it left to its template says so.
  const size = (value: number | null | undefined, unit: string, name: string) =>
    value === null || value === undefined ? `template ${name}` : `${value}${unit}`;
  const sized = resources && [resources.vcpu, resources.memory_mib, resources.disk_mib].some((v) => v !== null && v !== undefined);
  const managedBy = facts.lifecycle?.managed_by;

  return (
    <SectionPanel>
      <div
        style={{
          display: 'grid',
          gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 250px), 1fr))',
          gap: '16px 28px',
          overflowWrap: 'anywhere',
        }}
      >
        <Group
          title="State"
          extra={facts.fetchedAtMs !== null ? (
            <Text type="secondary" className="space-tabular" style={{ fontSize: 12 }}>debug view read at {new Date(facts.fetchedAtMs).toLocaleTimeString()}</Text>
          ) : null}
          lead={pending && !nodeOnlyRow ? null : <Text>{stateSentence(state)}</Text>}
        >
          {!nodeOnlyRow ? (
            <Descriptions.Item label="Stored lifecycle">
              {facts.lifecycle ? <Text strong>{state.stored ?? '-'}</Text> : notRead(pending)}
            </Descriptions.Item>
          ) : null}
          {!nodeOnlyRow ? (
            <Descriptions.Item label="Node reports">
              {!facts.read || resourcesUnread ? notRead(pending && !resourcesUnread)
                : state.reported ? <Text strong>{state.reported}</Text> : <Text type="secondary">no status</Text>}
            </Descriptions.Item>
          ) : null}
          {reportedBy ? (
            <Descriptions.Item label="Reported by">
              <Space size={4} wrap>
                {state.reporterIsNode
                  ? nodeLink(reportedBy.nodeId, 'its node')
                  : nodeLink(reportedBy.nodeId, reportedBy.k8sNodeName || reportedBy.address || reportedBy.nodeId?.slice(0, 8) || 'unknown node')}
                {state.reportRecordedAtMs !== null ? (
                  // One tooltip per element: the word explains the time, and
                  // the time gives its local clock time.
                  <Text type="secondary">
                    {'· '}
                    <Tooltip title="When the control plane last wrote the node's report of this sandbox. Some reports are written only when they change, so this can be older than the node's last report.">
                      <span>recorded</span>
                    </Tooltip>
                    {' '}{when(state.reportRecordedAtMs)}
                  </Text>
                ) : null}
                {reportedBy.nodeId && node && !state.reporterIsNode ? <Text>· not the node it is placed on</Text> : null}
              </Space>
            </Descriptions.Item>
          ) : null}
          {state.inFlight.length ? (
            <Descriptions.Item label="In flight">
              <Space orientation="vertical" size={0}>
                {state.inFlight.map((op) => (
                  <span key={op.id}><code className="space-mono">{op.kind}</code> {op.state}{op.requestedAtMs !== null ? <>, requested {when(op.requestedAtMs)}</> : null}</span>
                ))}
              </Space>
            </Descriptions.Item>
          ) : null}
          {state.placement ? (
            <Descriptions.Item label="Placement">
              <span>{state.placement}{state.placementChangedAtMs !== null ? <Text type="secondary"> · changed {when(state.placementChangedAtMs)}</Text> : null}</span>
            </Descriptions.Item>
          ) : null}
          {state.policy !== null ? (
            <Descriptions.Item label="Auto lifecycle">
              <Space orientation="vertical" size={0}>
                <span>{state.policy}</span>
                {state.nextAutoEventAtMs !== null ? <Text type="secondary">next automatic event {when(state.nextAutoEventAtMs, undefined, true)}</Text> : null}
              </Space>
            </Descriptions.Item>
          ) : null}
        </Group>

        <Group title="Where">
          <Descriptions.Item label="Node">
            {node ? (
              <Space orientation="vertical" size={0}>
                {nodeLink(node.id, node.label)}
                {nodeFacts(node.role, node.k8sNodeName && node.k8sNodeName !== node.label ? node.k8sNodeName : null, node.address !== node.label ? node.address : null)}
              </Space>
            ) : nodeOnlyRow
              ? <Text type="secondary">not named: the row does not say which node reports it</Text>
              : <Text type="secondary">unassigned</Text>}
          </Descriptions.Item>
          {targetNode ? (
            <Descriptions.Item label="Target node">
              <Space orientation="vertical" size={0}>
                {nodeLink(targetNode.id, targetNode.label)}
                {nodeFacts(targetNode.role)}
              </Space>
            </Descriptions.Item>
          ) : null}
          {activePod ? (
            <Descriptions.Item label="Pod">
              <Space orientation="vertical" size={0}>
                <Tooltip title={activePod.pod_name}>
                  <Text code copyable={{ text: activePod.pod_name }} className="space-mono" style={{ fontSize: 11.5 }}>
                    {activePod.pod_name.length > 34 ? `${activePod.pod_name.slice(0, 18)}…${activePod.pod_name.slice(-10)}` : activePod.pod_name}
                  </Text>
                </Tooltip>
                <Text type="secondary" style={{ fontSize: 12.5 }}>{activePod.state}, generation {activePod.generation}{activePod.pod_ip ? `, ${activePod.pod_ip}` : ''}</Text>
              </Space>
            </Descriptions.Item>
          ) : null}
          {sandbox.runtime ? <Descriptions.Item label="Runtime">{sandbox.runtime}</Descriptions.Item> : null}
          {sandbox.pid !== null && sandbox.pid !== undefined ? (
            <Descriptions.Item label="PID"><span className="space-mono space-tabular">{sandbox.pid}</span></Descriptions.Item>
          ) : null}
        </Group>

        <Group title="What">
          <Descriptions.Item label="Template">{fields.template}</Descriptions.Item>
          {fields.releaseTags ? <Descriptions.Item label="Release tags">{fields.releaseTags}</Descriptions.Item> : null}
          {fields.spaced ? <Descriptions.Item label="spaced">{fields.spaced}</Descriptions.Item> : null}
          {fields.imageHash ? <Descriptions.Item label="Image hash">{fields.imageHash}</Descriptions.Item> : null}
          {nodeOnlyRow ? null : (
            <Descriptions.Item label="Size">
              {!resources ? notRead(pending)
                : !sized ? 'template defaults'
                  : <span className="space-tabular">{`${size(resources.vcpu, ' vCPU', 'vCPU')} · ${size(resources.memory_mib, ' MiB memory', 'memory')} · ${size(resources.disk_mib, ' MiB disk', 'disk')}`}</span>}
            </Descriptions.Item>
          )}
          {sandbox.disk_usage_bytes !== null && sandbox.disk_usage_bytes !== undefined ? (
            <Descriptions.Item label="Disk used"><span className="space-tabular">{formatBytes(sandbox.disk_usage_bytes)}</span></Descriptions.Item>
          ) : null}
          {observed && (observed.network_rx_bytes !== null || observed.network_tx_bytes !== null) ? (
            <Descriptions.Item label="Network rx / tx">
              <span className="space-tabular">{formatBytes(observed.network_rx_bytes)} / {formatBytes(observed.network_tx_bytes)}</span>
            </Descriptions.Item>
          ) : null}
        </Group>

        <Group title="Who and when">
          <Descriptions.Item label="Org"><OrgLink orgId={sandbox.org_id} /></Descriptions.Item>
          <Descriptions.Item label="Owner">
            {sandbox.user_id || !sandbox.user ? <UserLink userId={sandbox.user_id} /> : <Text>{sandbox.user}</Text>}
          </Descriptions.Item>
          {managedBy ? <Descriptions.Item label="Managed by">{managedBy}</Descriptions.Item> : null}
          {sandbox.pool_template ? <Descriptions.Item label="Pool template">{sandbox.pool_template}</Descriptions.Item> : null}
          {activityTimes(sandbox).map((time) => (
            <Descriptions.Item key={time.key} label={time.label}>
              {time.atMs === null ? <Text type="secondary">none recorded</Text> : when(time.atMs)}
            </Descriptions.Item>
          ))}
          {sandbox.uptime ? <Descriptions.Item label="Uptime"><span className="space-tabular">{sandbox.uptime}</span></Descriptions.Item> : null}
        </Group>
      </div>
    </SectionPanel>
  );
}

// In place of the overview's cards the debug view fills, for a sandbox only a
// node reports: the route answers 404 for it, as expected. The Snapshots tab
// says for itself what it holds for such a sandbox.
export function NodeOnlyNote() {
  return (
    <SectionPanel>
      <Text type="secondary">
        No timeline, pods, environment or ports: the control plane has no row for a sandbox only a node reports.
      </Text>
    </SectionPanel>
  );
}

import { ConfirmAction } from '@/components/confirm-action';
import { Suspense, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { Link, useLocation, useSearchParams } from 'wouter';
import styles from './inventory.module.css';
import { actionConfirmation, actionTargetKey, sandboxActions, type SandboxAction } from '@/lib/sandbox-actions';
import { lookupScopeText, orgOptionLabels, parseOrgParam, scopedRefreshKey } from '@/lib/org-filter';
import {
  STORED_LIFECYCLE_FILTER_STATES,
  chooseAppliedStatuses,
  splitStatusFilter,
  statusFilterKey,
  statusFilterOptions,
  storedLifecycles,
} from '@/lib/sandbox-lifecycle';
import {
  DEFAULT_LIST_LIMIT,
  LIST_LIMIT_OPTIONS,
  listIsCapped,
  matchesSandboxQuery,
  parseListLimit,
  sandboxLabelOrId,
  sandboxQuery,
  sandboxSearch,
} from '@/lib/sandbox-id';
import {
  createConsoleSandboxForOrg,
  forceConsoleSandboxAction,
  getConsoleSandbox,
  getConsoleSandboxList,
  getConsoleSnapshots,
  getPublicPage,
  postPublicOperation,
  publicTemplateToConsoleTemplate,
  updateConsoleSandbox,
  waitForAdminOperation,
  waitForPublicOperation,
} from '@/lib/public-api';
import { adminApi } from '@/lib/api';
import {
  CREATED_AGES,
  FIRST_PAGE,
  ListSelection,
  OlderFormatAnswer,
  PAGE_SIZE_OPTIONS,
  createdAgeMs,
  fragmentSearchScope,
  idSearchScope,
  isSearchUnsupported,
  listRequestQuery,
  listSections,
  loadedRowFilter,
  nodeReportedPlacement,
  parseListLink,
  parsePageSize,
  sameScope,
  sandboxUserLabel,
  showsOlderFormat,
  templateFilterOptions,
  templateTooltipRows,
  type AgeWindow,
  type CreatedAge,
  type ListMode,
  type ListScope,
  type NodeFilter,
  type OlderThan,
  nodeFilterMatches,
  type PagePosition,
  type SandboxListFilters,
} from '@/lib/sandbox-list';
import {
  CreateDraftSession,
  OperationFailedError,
  createFailureText,
  settleAcceptedCreate,
  type CreateOutcome,
} from '@/lib/accepted-create';
import {
  SNAPSHOTS_NOT_ENABLED,
  SNAPSHOTS_OTHER_ORG_UNSUPPORTED,
  isHiddenOperationError,
} from '@/lib/hidden-operations';
import { PrefixRequests, supplementalMatches } from '@/lib/prefix-search';
import { useAuth } from '@/lib/auth';
import { isOwnOrg } from '@/lib/own-org';
import {
  canCreateWithOwner,
  crossOrgCreateTarget,
  ownerOptionLabel,
  sandboxOwner,
  sandboxOwnerText,
  type OwnerUsers,
} from '@/lib/sandbox-owner';
import {
  AdminNodeResponse,
  AutoLifecyclePolicy,
  NetworkPolicyV1,
  Organization,
  PublicTemplate,
  Sandbox,
  SnapshotInfo,
  Template,
  User,
} from '@/lib/types';
import { formatBytes } from '@/lib/sandbox-debug';
import { CATALOG_NOTE, CATALOG_TITLE, catalogEmptyText } from '@/lib/snapshot-catalog';
import { tablePagination, type TablePage } from '@/lib/table-pagination';
import {
  markViewRefreshed,
  runLockedViewRefresh,
  VIEW_REFRESH_INTERVAL_MS,
  VIEW_REFRESH_STALE_MS,
} from '@/lib/view-refresh';
import NetworkPolicyDesigner, {
  compactNetworkPolicyLabel,
} from '@/components/network-policy-designer';
import {
  AutoLifecycleEditor,
  disabledAutoLifecycle,
  formValueToPolicy,
  formatNextAutoEvent,
  policyToFormValue,
  summarizeAutoLifecycle,
} from '@/components/auto-lifecycle';
import { PageHeader, SectionPanel, StatusPill, stackColumns, type SemanticTone } from '@/components/ui-primitives';
import {
  Alert, App, Table, Button, Dropdown, Form, Input, Pagination, Select, Typography, Space, Tag, Tooltip, Checkbox, Modal,
} from 'antd';
import type { MenuProps } from 'antd';
import {
  IconAdjustmentsHorizontal,
  IconCamera,
  IconChevronDown,
  IconChevronLeft,
  IconChevronRight,
  IconClock,
  IconCopy,
  IconDeviceFloppy,
  IconDotsVertical,
  IconExternalLink,
  IconHelpCircle,
  IconLock,
  IconNetwork,
  IconPlayerPause,
  IconPlayerPlay,
  IconPlayerStop,
  IconPlus,
  IconRefresh,
  IconRestore,
  IconSearch,
  IconTrash,
} from '@tabler/icons-react';
import type { ColumnsType } from 'antd/es/table';

const { Text } = Typography;
const SANDBOXES_VIEW_REFRESH_KEY = 'dashboard:sandboxes';
const LARGE_LIST_STALE_MS = 15_000;
const INVENTORY_WIDTH = 950;
const EXPAND_WIDTH = 44;

type TriagePreset = 'all' | 'attention' | 'stuck' | 'unassigned' | 'running' | 'suspended_paused' | 'stopped';
const TRIAGE_PRESETS: readonly TriagePreset[] = [
  'all',
  'attention',
  'stuck',
  'unassigned',
  'running',
  'suspended_paused',
  'stopped',
];

const STUCK_STATUSES = ['creating', 'starting', 'suspending', 'restoring', 'deleting'];

const TRIAGE_STATUS_MAP: Record<TriagePreset, string[]> = {
  all: [],
  attention: ['failed', 'quarantined'],
  stuck: STUCK_STATUSES,
  unassigned: [],
  running: ['started'],
  suspended_paused: ['suspended', 'paused'],
  stopped: ['stopped'],
};

const TRIAGE_LENS_OPTIONS: ReadonlyArray<{ key: TriagePreset; label: string; title?: string }> = [
  { key: 'all', label: 'All' },
  { key: 'attention', label: 'Needs attention' },
  {
    key: 'stuck',
    label: 'Transitional (>1h old)',
    title: 'Sandboxes in a transitional lifecycle state created more than 1 hour ago (creation-age filter)',
  },
  { key: 'unassigned', label: 'Unassigned' },
  { key: 'running', label: 'Running' },
  { key: 'suspended_paused', label: 'Suspended & paused' },
  { key: 'stopped', label: 'Stopped' },
];

function parseTriageParam(raw: string | null): TriagePreset | null {
  if (!raw) return null;
  const normalized = raw.trim().toLowerCase();
  return TRIAGE_PRESETS.includes(normalized as TriagePreset) ? (normalized as TriagePreset) : null;
}

function deriveTriage({
  statuses,
  olderThan,
  nodeFilter,
  nodeIdFilter,
}: {
  statuses: string[];
  olderThan: OlderThan;
  nodeFilter: NodeFilter;
  nodeIdFilter: string | null;
}): TriagePreset | null {
  const sorted = [...statuses].sort().join(',');
  if (!nodeIdFilter && nodeFilter === 'unassigned' && statuses.length === 0 && olderThan === 'any') {
    return 'unassigned';
  }
  if (
    !nodeIdFilter &&
    nodeFilter === 'any' &&
    olderThan === '1h' &&
    sorted === [...STUCK_STATUSES].sort().join(',')
  ) {
    return 'stuck';
  }
  if (nodeIdFilter || nodeFilter !== 'any' || olderThan !== 'any') {
    return null;
  }
  if (statuses.length === 0) return 'all';
  for (const preset of ['attention', 'running', 'suspended_paused', 'stopped'] as const) {
    if ([...TRIAGE_STATUS_MAP[preset]].sort().join(',') === sorted) return preset;
  }
  return null;
}

// See `scopedRefreshKey`: each org and load size of a sampled list keeps its
// own timestamp, and so does each page of a paged list, with its filters.
// The key holds relative creation-time bounds as chosen, so it does not
// change from one poll to the next.
function sandboxesRefreshKey(scope: ListScope): string {
  return scope.mode === 'sampled'
    ? scopedRefreshKey(SANDBOXES_VIEW_REFRESH_KEY, scope.limit, DEFAULT_LIST_LIMIT, scope.filters.org)
    : `${SANDBOXES_VIEW_REFRESH_KEY}:paged:${scope.key}`;
}

class RefreshSkipped extends Error {}
const SCOPE_CHANGED = 'the selected page, filters or size changed';
const VERSION_CHANGED = 'the API changed version while this page was open';
class ShownListError extends Error {}
const alreadyReported = (err: unknown) => err instanceof RefreshSkipped || err instanceof ShownListError;
const REFRESH_CLICK_COOLDOWN_MS = 3000;

function beyondPageSearched(prefix: string | null, idSearch: string | null): string {
  if (idSearch === null) {
    return `Names and IDs starting with "${prefix}", not already listed above. Searched on the server with the filters above: names that start with it, case-sensitively, and IDs that start with it. Names and IDs that contain it elsewhere, such as an ID ending in the ID column's label, match on the page above only.`;
  }
  const ids = `IDs that end with the hex digits of "${idSearch}" or, from 8 digits, start with them`;
  if (prefix === null) return `Matches not already listed above. Searched on the server with the filters above: ${ids}.`;
  return `Matches not already listed above. Searched on the server with the filters above: names and IDs that start with "${prefix}", case-sensitively, and ${ids}. Names and IDs that contain it elsewhere match on the page above only.`;
}

const SANDBOX_RUNTIME = 'fc';
const DEFAULT_AGE_WINDOW: AgeWindow = 'all';
const DEFAULT_NODE_FILTER: NodeFilter = 'any';

const AGE_WINDOW_OPTIONS: { value: AgeWindow; label: string; ms: number | null }[] = [
  { value: '1h',  label: 'Last 1h',     ms: CREATED_AGES['1h'] },
  { value: '24h', label: 'Last 24h',    ms: CREATED_AGES['24h'] },
  { value: '7d',  label: 'Last 7 days', ms: CREATED_AGES['7d'] },
  { value: '30d', label: 'Last 30 days',ms: CREATED_AGES['30d'] },
  { value: '90d', label: 'Last 90 days',ms: CREATED_AGES['90d'] },
  { value: '1y',  label: 'Last year',   ms: CREATED_AGES['1y'] },
  { value: 'all', label: 'All time',    ms: null },
];

const OLDER_THAN_OPTIONS: { value: OlderThan; label: string; ms: number | null }[] = [
  { value: 'any', label: 'Older than: any', ms: null },
  ...AGE_WINDOW_OPTIONS.filter((opt) => opt.ms !== null).map((opt) => ({
    value: opt.value as OlderThan,
    label: `Older than ${opt.label.replace(/^Last /, '')}`,
    ms: opt.ms,
  })),
];
const ageWindowAge = (value: AgeWindow): CreatedAge | null => (value === 'all' ? null : value);
const olderThanAge = (value: OlderThan): CreatedAge | null => (value === 'any' ? null : value);
const ageWindowMs = (value: AgeWindow) => createdAgeMs(ageWindowAge(value));
const olderThanMs = (value: OlderThan) => createdAgeMs(olderThanAge(value));

function normalizeAgeWindowForOlderThan(age: AgeWindow, older: OlderThan): AgeWindow {
  const within = ageWindowMs(age);
  const olderMs = olderThanMs(older);
  if (within !== null && olderMs !== null && olderMs >= within) {
    return DEFAULT_AGE_WINDOW;
  }
  return age;
}

interface FilterInputs {
  org: string | null;
  statuses: string[];
  template: string | null;
  nodeId: string | null;
  assigned: NodeFilter;
  user: string | null;
  age: AgeWindow;
  older: OlderThan;
  prefix: string;
}

function serverFilters(inputs: FilterInputs): SandboxListFilters {
  return {
    org: inputs.org,
    lifecycles: storedLifecycles(inputs.statuses),
    template: inputs.template,
    nodeId: inputs.nodeId,
    assigned: inputs.nodeId ? 'any' : inputs.assigned,
    userId: inputs.user,
    createdWithin: ageWindowAge(inputs.age),
    olderThan: olderThanAge(inputs.older),
    prefix: inputs.prefix,
    search: '',
  };
}

function formatRelativeTime(value: string | null | undefined, nowMs: number) {
  if (!value) return '-';
  const timestamp = Date.parse(value);
  if (!Number.isFinite(timestamp)) return '-';
  const seconds = Math.max(0, Math.floor((nowMs - timestamp) / 1000));
  if (seconds < 60) return 'just now';
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}m ago`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h ago`;
  const days = Math.floor(hours / 24);
  if (days < 30) return `${days}d ago`;
  const months = Math.floor(days / 30);
  if (months < 12) return `${months}mo ago`;
  return `${Math.floor(days / 365)}y ago`;
}

type ActivitySource = 'action' | 'command' | 'activity';

function parseTimestampMs(value: string | null | undefined): number | null {
  if (!value) return null;
  const timestamp = Date.parse(value);
  return Number.isFinite(timestamp) ? timestamp : null;
}

function latestSandboxActivity(record: Sandbox): { at: string | null; source: ActivitySource | null } {
  const accessMs = parseTimestampMs(record.last_access_at);
  const commandMs = parseTimestampMs(record.last_command_at);

  if (commandMs !== null && (accessMs === null || commandMs >= accessMs)) {
    return { at: record.last_command_at, source: 'command' };
  }
  if (accessMs !== null) {
    return { at: record.last_access_at, source: 'action' };
  }
  return record.last_used_at ? { at: record.last_used_at, source: 'activity' } : { at: null, source: null };
}

function activityTimeCell(record: Sandbox, nowMs: number) {
  const activity = latestSandboxActivity(record);
  if (!activity.at || !activity.source) return <span style={{ color: 'var(--fg-tertiary)' }}>-</span>;
  const timestamp = Date.parse(activity.at);
  if (!Number.isFinite(timestamp)) return <span style={{ color: 'var(--fg-tertiary)' }}>-</span>;
  const label = formatRelativeTime(activity.at, nowMs);
  const sourceLabel =
    activity.source === 'command' ? 'command' : activity.source === 'action' ? 'action' : 'activity';
  return (
    <Tooltip
      title={
        <Space orientation="vertical" size={0}>
          <span>{`Last ${sourceLabel}: ${new Date(timestamp).toLocaleString()}`}</span>
          {record.updated_at ? (
            <span>{`Row updated: ${formatRelativeTime(record.updated_at, nowMs)}`}</span>
          ) : null}
        </Space>
      }
    >
      <span
        className="space-tabular"
        style={{
          fontSize: 'var(--type-compact)',
          color: activity.source === 'command' ? 'var(--fg-primary)' : 'var(--fg-secondary)',
          whiteSpace: 'normal',
        }}
      >
        {label}
      </span>
    </Tooltip>
  );
}

function statusTone(status: string | null): SemanticTone {
  if (!status) return 'neutral';
  switch (status) {
    case 'started':
    case 'running':
      return 'positive';
    case 'created':
    case 'paused':
    case 'cleanup_required':
      return 'warning';
    case 'suspended':
      return 'info';
    case 'failed':
    case 'quarantined':
    case 'cleanup_failed':
      return 'negative';
    default:
      return status.endsWith('ing') ? 'info' : 'neutral';
  }
}

function statusPill(status: string | null, failureReason?: string | null) {
  const pill = <StatusPill tone={statusTone(status)}>{status || 'unknown'}</StatusPill>;
  if (failureReason && failureReason.trim().length > 0) {
    return (
      <Tooltip title={failureReason}>
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 5 }}>
          {pill}
          <span className={styles.failureDot} aria-label="Failure reason available" />
        </span>
      </Tooltip>
    );
  }
  return pill;
}

function templateTooltip(sandbox: Sandbox, templateName: string, contentHash: string | null | undefined) {
  const rows = templateTooltipRows(templateName, contentHash, sandbox.release_tags);
  return (
    <div>
      {rows.map((row) => (
        <div key={row.label}><strong>{row.label}:</strong> {row.value}</div>
      ))}
    </div>
  );
}

function isPoolSandbox(sandbox: Sandbox) {
  return sandbox.resource_type === 'pool_slot';
}

function sandboxResourceTag(sandbox: Sandbox) {
  switch (sandbox.resource_type) {
    case 'pool_slot':
      return (
        <Tooltip title={sandbox.pool_id ? `Warm-pool slot of pool ${sandbox.pool_id}` : 'Warm-pool slot'}>
          <span><StatusPill tone="info">Pool slot</StatusPill></span>
        </Tooltip>
      );
    case 'observed_local':
      return <StatusPill tone="neutral">Observed local</StatusPill>;
    default:
      return null;
  }
}

function encryptedTag(sandbox: Sandbox) {
  if (!sandbox.volume_encryption) return null;
  return (
    <Tooltip title="BYOK: this sandbox runs on encrypted volumes keyed to its org's master key">
      <span>
        <StatusPill tone="neutral" icon={<IconLock size={11} stroke={1.75} />}>
          encrypted
        </StatusPill>
      </span>
    </Tooltip>
  );
}

function snapshotsPanelAvailable(sandbox: Sandbox) {
  return !isPoolSandbox(sandbox) && (Boolean(sandbox.snapshots_enabled_desired) || Boolean(sandbox.snapshots_enabled));
}

function hasAutoLifecyclePolicy(policy: Sandbox['auto_lifecycle']) {
  return summarizeAutoLifecycle(policy) !== 'off';
}

function snapshotsToggleTitle(sandbox: Sandbox) {
  if (sandbox.pool_template) {
    return `Snapshots are disabled for pool sandboxes (${sandbox.pool_template})`;
  }
  const desired = !!sandbox.snapshots_enabled_desired;
  const observed = !!sandbox.snapshots_enabled;
  if (desired !== observed) {
    return desired
      ? 'Snapshots requested; waiting for node to enable'
      : 'Snapshots disable requested; waiting for node to disable';
  }
  return desired
    ? 'Snapshots enabled - click to disable'
    : 'Snapshots disabled - click to enable';
}

function formatSandboxNode(node: Sandbox['active_node']) {
  if (!node) return null;
  return node.name || node.address || node.id.slice(0, 8);
}

function sandboxNodeTooltipRows(
  node: Sandbox['active_node'],
  source: 'active',
) {
  if (!node) return [];
  return [
    ['Source', source],
    ['Name', node.name || '-'],
    ['Role', node.role || 'node'],
    ['Managed by', node.managed_by || '-'],
    ['Address', node.address || '-'],
    ['ID', node.id],
  ];
}

function sandboxNodeTooltip(rows: string[][], title?: string) {
  return (
    <div>
      {title ? <div><strong>{title}</strong></div> : null}
      {rows.map(([label, value], index) => (
        <div key={`${label}-${index}`}>
          <strong>{label}:</strong> {value}
        </div>
      ))}
    </div>
  );
}

// Preserve the end of numbered names even when a common prefix fills the cell.
function DistinctLabel({ value }: { value: string }) {
  const chars = Array.from(value);
  return (
    <span className={styles.distinctLabel}>
      <span>{chars.slice(0, -6).join('')}</span>
      <span>{chars.slice(-6).join('')}</span>
    </span>
  );
}

function sandboxNodeDisplay(sandbox: Sandbox) {
  const node = sandbox.active_node;
  const label = formatSandboxNode(node);
  if (!node || !label) return <span style={{ color: 'var(--fg-tertiary)' }}>-</span>;
  const shortHost = label.replace(/\.ec2\.internal$/i, '');

  return (
    <Tooltip title={sandboxNodeTooltip(sandboxNodeTooltipRows(node, 'active'))} trigger={['hover', 'focus']}>
      <Link
        href={`/dashboard/nodes/${node.id}`}
        onClick={(event) => event.stopPropagation()}
        className={`space-table-link space-mono ${styles.cellEllipsis} ${styles.metaLink}`}
      >
        <DistinctLabel value={shortHost} />
      </Link>
    </Tooltip>
  );
}

function FilterHelp({ label, children }: { label: string; children: string }) {
  const [open, setOpen] = useState(false);
  return (
    <>
      <button
        type="button"
        className={styles.helpIcon}
        aria-label={label}
        aria-haspopup="dialog"
        onClick={() => setOpen(true)}
      >
        <IconHelpCircle size={16} stroke={1.75} />
      </button>
      <Modal title={label} open={open} onCancel={() => setOpen(false)} footer={null}>
        {children}
      </Modal>
    </>
  );
}

function SandboxActions({ record, menu, onAction }: {
  record: Sandbox;
  menu: MenuProps;
  onAction: (id: string, action: SandboxAction) => Promise<void>;
}) {
  const [confirm, setConfirm] = useState<'stop' | 'delete' | null>(null);
  const [menuOpen, setMenuOpen] = useState(false);
  const [busy, setBusy] = useState(false);
  const trigger = useRef<HTMLButtonElement>(null);
  const actions = sandboxActions(record);
  const { routine } = actions;
  const confirmation = confirm && actions[confirm] ? actionConfirmation(record, confirm) : null;
  const run = async (action: SandboxAction) => {
    if (busy) return;
    setBusy(true);
    try {
      await onAction(record.id, action);
    } finally {
      setBusy(false);
      setConfirm(null);
    }
  };
  const items: MenuProps['items'] = [...(menu.items ?? [])];
  if (actions.suspend || actions.stop || actions.delete) items.push({ type: 'divider' });
  if (actions.suspend) items.push({
    key: 'suspend', label: 'Suspend', icon: <IconDeviceFloppy size={15} />,
    onClick: () => void run('suspend'),
  });
  if (actions.stop) items.push({
    key: 'stop', label: 'Stop', icon: <IconPlayerStop size={15} />, danger: true,
    onClick: () => setConfirm('stop'),
  });
  if (actions.delete) items.push({
    key: 'delete', label: 'Delete', icon: <IconTrash size={15} />, danger: true,
    onClick: () => setConfirm('delete'),
  });

  return (
    <div className={styles.actionGroup} onClick={(event) => event.stopPropagation()}>
      {routine && (
        <Tooltip title={routine.label} trigger={['hover', 'focus']}>
          <Button
            type="text"
            size="small"
            disabled={busy}
            aria-label={routine.label}
            icon={routine.action === 'pause' ? <IconPlayerPause size={16} />
              : routine.action === 'restore' ? <IconRestore size={16} /> : <IconPlayerPlay size={16} />}
            onClick={() => void run(routine.action)}
          />
        </Tooltip>
      )}
      <Dropdown
        open={menuOpen}
        onOpenChange={setMenuOpen}
        autoFocus
        destroyOnHidden
        menu={{
          ...menu,
          items,
          onKeyDownCapture: (event) => {
            if (event.key !== 'Escape') return;
            // The dropdown's direct child is a tooltip, not the focusable button.
            event.preventDefault();
            event.stopPropagation();
            setMenuOpen(false);
            trigger.current?.focus();
          },
        }}
        trigger={['click']}
        placement="bottomRight"
        disabled={busy}
      >
        <Tooltip title="More sandbox actions" trigger={['hover', 'focus']}>
          <Button
            ref={trigger}
            type="text"
            size="small"
            disabled={busy}
            icon={<IconDotsVertical size={16} />}
            aria-label="More sandbox actions"
            aria-haspopup="menu"
            aria-expanded={menuOpen}
          />
        </Tooltip>
      </Dropdown>
      {confirm && confirmation && (
        <Modal
          open
          className="space-confirm-action"
          title={confirmation.title}
          okText={confirm === 'stop' ? 'Stop' : 'Delete'}
          okButtonProps={{ danger: true }}
          cancelButtonProps={{ autoFocus: true, disabled: busy }}
          confirmLoading={busy}
          closable={!busy}
          mask={{ closable: false }}
          keyboard={!busy}
          onCancel={() => {
            if (!busy) {
              setConfirm(null);
              trigger.current?.focus();
            }
          }}
          onOk={() => void run(confirm)}
        >
          {confirmation.description}
          {confirmation.scope && <div>{confirmation.scope}</div>}
        </Modal>
      )}
    </div>
  );
}

function SnapshotsPanel({ sandboxId, ownOrg }: { sandboxId: string; ownOrg: boolean }) {
  const { message } = App.useApp();
  const [snapshots, setSnapshots] = useState<SnapshotInfo[]>([]);
  const [more, setMore] = useState(false);
  const [loading, setLoading] = useState(true);
  const [snapshotsOff, setSnapshotsOff] = useState<string | null>(null);
  const [listFailed, setListFailed] = useState(false);
  const listingRequest = useRef(0);

  const list = () => {
    const request = ++listingRequest.current;
    setLoading(true);
    getConsoleSnapshots(sandboxId, { ownOrg })
      .then((listing) => {
        if (request !== listingRequest.current) return;
        if (listing.via === 'none') {
          setSnapshotsOff(SNAPSHOTS_OTHER_ORG_UNSUPPORTED);
          return;
        }
        setSnapshotsOff(null);
        setListFailed(false);
        setSnapshots(listing.rows);
        setMore(listing.via === 'admin' && listing.more);
      })
      .catch((err: any) => {
        if (request !== listingRequest.current) return;
        if (ownOrg && isHiddenOperationError(err)) {
          setSnapshotsOff(SNAPSHOTS_NOT_ENABLED);
          return;
        }
        setListFailed(true);
        message.error(err.message || 'failed to load snapshots');
      })
      .finally(() => {
        if (request === listingRequest.current) setLoading(false);
      });
  };

  useEffect(list, [sandboxId, ownOrg]);
  const relist = () => {
    setSnapshotsOff(null);
    list();
  };
  const refreshButton = (
    <Button size="small" icon={<IconRefresh size={14} stroke={1.75} />} loading={loading} onClick={relist}>
      Refresh
    </Button>
  );

  const formatSnapshotBytes = (n: number) => {
    if (n >= 1e9) return `${(n / 1e9).toFixed(1)} GB`;
    if (n >= 1e6) return `${(n / 1e6).toFixed(1)} MB`;
    if (n >= 1e3) return `${(n / 1e3).toFixed(1)} KB`;
    return `${n} B`;
  };

  const snapshotColumns: ColumnsType<SnapshotInfo> = [
    {
      title: 'Snapshot ID',
      dataIndex: 'id',
      fixed: 'left',
      width: 220,
      render: (v: string) => <span className="space-mono" style={{ overflowWrap: 'anywhere' }}>{v}</span>,
    },
    { title: 'Type', dataIndex: 'type', width: 80 },
    { title: 'State', dataIndex: 'state', width: 100, render: (v: string) => <StatusPill tone={v === 'ready' ? 'positive' : v === 'failed' ? 'negative' : 'neutral'}>{v}</StatusPill> },
    {
      title: 'Timestamp', dataIndex: 'timestamp', width: 200,
      render: (v: string | null) => {
        if (!v) return '-';
        if (v.length >= 16) {
          const iso = `${v.slice(0,4)}-${v.slice(4,6)}-${v.slice(6,8)}T${v.slice(9,11)}:${v.slice(11,13)}:${v.slice(13,15)}Z`;
          const d = new Date(iso);
          if (!isNaN(d.getTime())) {
            return (
              <span className="space-tabular">
                {new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'medium' }).format(d)}
              </span>
            );
          }
        }
        const d = new Date(v);
        if (!isNaN(d.getTime())) {
          return (
            <span className="space-tabular">
              {new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'medium' }).format(d)}
            </span>
          );
        }
        return <span className="space-tabular">{v}</span>;
      },
    },
    { title: 'Size', dataIndex: 'size_bytes', width: 100, render: (v: number | null) => <span className="space-tabular">{v == null ? '—' : v ? formatSnapshotBytes(v) : '0 B'}</span> },
  ];

  if (snapshotsOff) {
    return (
      <div className={styles.snapshotsPanel}>
        <div className={styles.snapshotsHeader}>
          <Space size={8} align="center">
            <IconCamera size={15} stroke={1.75} style={{ color: 'var(--fg-secondary)' }} />
            <Text strong>Snapshots</Text>
          </Space>
          {refreshButton}
        </div>
        <Text type="secondary">{snapshotsOff}</Text>
      </div>
    );
  }

  return (
    <div className={styles.snapshotsPanel}>
      <div className={styles.snapshotsHeader}>
        <Space size={10} wrap align="center">
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
            <IconCamera size={15} stroke={1.75} style={{ color: 'var(--fg-secondary)' }} />
            <Text strong>Snapshots</Text>
          </span>
          <Link href={`/dashboard/sandboxes/${sandboxId}?tab=snapshots`}>
            <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>Roll back from the sandbox page</Text>
          </Link>
        </Space>
        {refreshButton}
      </div>
      <div style={{ marginBottom: 8 }}>
        <Text strong style={{ fontSize: 'var(--type-caption)' }}>{CATALOG_TITLE}</Text>{' '}
        <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>{CATALOG_NOTE}</Text>
      </div>
      <Table
        columns={snapshotColumns}
        dataSource={snapshots}
        rowKey="id"
        loading={loading}
        size="small"
        className="compact-table space-pinned-inventory"
        scroll={{ x: 700 }}
        tableLayout="fixed"
        pagination={tablePagination('snapshots', 10)}
        locale={{ emptyText: catalogEmptyText(listFailed, null) }}
        footer={more ? () => <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>The newest {snapshots.length} snapshots; older ones are not listed.</Text> : undefined}
      />
    </div>
  );
}

export default function SandboxesPageRoute() {
  return (
    <Suspense fallback={null}>
      <SandboxesPage />
    </Suspense>
  );
}

type InventoryVisit = {
  scopeKey: string;
  position: PagePosition;
  sampledPage: TablePage;
  moreFiltersOpen: boolean;
  scrollY?: number;
};

function SandboxesPage() {
  const { message } = App.useApp();
  const [sandboxes, setSandboxes] = useState<Sandbox[]>([]);
  const [templates, setTemplates] = useState<Template[]>([]);
  const [adminTemplateNames, setAdminTemplateNames] = useState<string[] | null | undefined>(undefined);
  const [templateSearch, setTemplateSearch] = useState('');
  const { org: authOrg } = useAuth();
  const [orgs, setOrgs] = useState<Organization[]>([]);
  const [nodes, setNodes] = useState<AdminNodeResponse[]>([]);
  const [nodesLoading, setNodesLoading] = useState(true);
  const [nodesError, setNodesError] = useState<string | null>(null);
  const nodesRequestRef = useRef(0);
  const [loading, setLoading] = useState(true);
  const loadingRef = useRef(true);
  const [form] = Form.useForm();
  const [createLifecycleForm] = Form.useForm();
  const [createLifecycleModalOpen, setCreateLifecycleModalOpen] = useState(false);
  const [customCreateAutoLifecycle, setCustomCreateAutoLifecycle] = useState<AutoLifecyclePolicy | null>(null);
  const [lifecycleForm] = Form.useForm();
  const [editingLifecycleSandbox, setEditingLifecycleSandbox] = useState<Sandbox | null>(null);
  const [editingNetworkSandbox, setEditingNetworkSandbox] = useState<Sandbox | null>(null);
  const [manualRefreshing, setManualRefreshing] = useState(false);
  const [creating, setCreating] = useState(false);
  const [ownerUsers, setOwnerUsers] = useState<OwnerUsers | null>(null);
  const [ownerUsersReload, setOwnerUsersReload] = useState(0);
  const [refreshCooldown, setRefreshCooldown] = useState(false);
  const [nowMs, setNowMs] = useState(() => Date.now());
  const refreshCooldownRef = useRef(false);
  const refreshCooldownTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const [searchParams] = useSearchParams();
  const [pathname] = useLocation();
  const [visit] = useState<InventoryVisit | undefined>(() => window.history.state?.sandboxList);

  type CreateModalDraft = { template: string | undefined; customAutoLifecycle: AutoLifecyclePolicy | null };
  const createSessionRef = useRef<CreateDraftSession<CreateModalDraft> | null>(null);
  if (!createSessionRef.current) {
    const initialSession = new CreateDraftSession<CreateModalDraft>();
    if (searchParams.get('create') === '1') {
      initialSession.openFresh({ template: undefined, customAutoLifecycle: null });
    }
    createSessionRef.current = initialSession;
  }
  const createSession = createSessionRef.current;

  const [createModalOpen, setCreateModalOpen] = useState(() => createSession.open);
  const openCreateModal = () => {
    if (!createSession.openFresh({ template: templates[0]?.name, customAutoLifecycle: null })) return;
    form.resetFields();
    form.setFieldsValue({ template: templates[0]?.name });
    setCustomCreateAutoLifecycle(null);
    setCreateLifecycleModalOpen(false);
    createLifecycleForm.resetFields();
    setCreateModalOpen(true);
  };
  const closeCreateModal = () => {
    if (!createSession.dismiss()) return;
    setCreateModalOpen(false);
  };

  const [link] = useState(() => {
    const parsed = parseListLink(searchParams);
    const rawOrg = searchParams.get('org')?.trim();
    if (rawOrg && !parseOrgParam(rawOrg)) parsed.ignored.push({ param: 'org', value: rawOrg, reason: 'not an organization ID' });
    return parsed;
  });
  const [linkNoticeOpen, setLinkNoticeOpen] = useState(link.ignored.length > 0);
  const [idFilter, setIdFilter] = useState(() => searchParams.get('id') ?? '');
  const [templateFilter, setTemplateFilter] = useState<string | null>(link.template);
  const [initialTriage] = useState<TriagePreset | null>(() => parseTriageParam(searchParams.get('triage')));
  const explicitNodeAny = searchParams.get('node')?.trim() === 'any';
  const explicitOlderAny = searchParams.get('older')?.trim() === 'any';
  const [statusFilter, setStatusFilter] = useState<string[]>(() => {
    if (link.statuses.length > 0) return link.statuses;
    if (initialTriage && initialTriage !== 'all') return TRIAGE_STATUS_MAP[initialTriage];
    return [];
  });
  const [userFilter, setUserFilter] = useState<string | null>(link.user);
  const [nodeIdFilter, setNodeIdFilter] = useState<string | null>(link.nodeId);
  const [nodeFilter, setNodeFilter] = useState<NodeFilter>(() => {
    if (link.nodeId) return 'any';
    if (link.node !== DEFAULT_NODE_FILTER) return link.node;
    if (explicitNodeAny) return 'any';
    return initialTriage === 'unassigned' ? 'unassigned' : DEFAULT_NODE_FILTER;
  });
  const initialOlderThan: OlderThan = link.older !== 'any'
    ? link.older
    : explicitOlderAny
      ? 'any'
      : (initialTriage === 'stuck' ? '1h' : 'any');
  const [ageWindow, setAgeWindow] = useState<AgeWindow>(() => normalizeAgeWindowForOlderThan(link.age, initialOlderThan));
  const [olderThan, setOlderThan] = useState<OlderThan>(initialOlderThan);
  const [listLimit, setListLimit] = useState(() => parseListLimit(searchParams.get('limit')));
  const [pageSize, setPageSize] = useState(link.pageSize);
  const [sampledPage, setSampledPage] = useState<TablePage>(visit?.sampledPage ?? { current: 1, pageSize: 25 });
  const [loadedScope, setLoadedScope] = useState<ListScope | null>(null);
  const [listMode, setListMode] = useState<ListMode>('paged');
  const [listGeneration, setListGeneration] = useState(0);
  const [orgFilter, setOrgFilter] = useState<string | null>(() => parseOrgParam(searchParams.get('org')));
  const [moreFiltersOpen, setMoreFiltersOpen] = useState(() => visit?.moreFiltersOpen ?? (
    link.age !== DEFAULT_AGE_WINDOW || link.older !== 'any' || link.statuses.length > 0
  ));

  const query = useMemo(() => sandboxQuery(idFilter), [idFilter]);
  const [serverSearch, setServerSearch] = useState(true);
  const statusSplit = useMemo(() => splitStatusFilter(listMode === 'paged', statusFilter), [listMode, statusFilter]);
  const search = useMemo(() => sandboxSearch(idFilter, listMode, serverSearch), [idFilter, listMode, serverSearch]);
  const pagedSearch = useMemo(() => sandboxSearch(idFilter, 'paged', serverSearch), [idFilter, serverSearch]);
  const filterInputs: FilterInputs = {
    org: orgFilter,
    statuses: splitStatusFilter(true, statusFilter).applied,
    template: templateFilter,
    nodeId: nodeIdFilter,
    assigned: nodeIdFilter ? 'any' : nodeFilter,
    user: userFilter,
    age: ageWindow,
    older: olderThan,
    prefix: pagedSearch.kind === 'prefix' ? pagedSearch.prefix : '',
  };
  const filterInputsKey = JSON.stringify(filterInputs);
  const appliedInputsRef = useRef({ key: filterInputsKey, prefix: filterInputs.prefix });
  const [selection] = useState(() => {
    const initial = new ListSelection({ filters: serverFilters(filterInputs), pageSize, sampleSize: listLimit });
    // The URL can change before a debounced filter takes effect. Never reuse
    // a cursor unless the URL's filters and page size still match its scope.
    if (visit && Array.isArray(visit.position?.cursors)) {
      initial.goTo(visit.position);
      if (initial.selected.key !== visit.scopeKey) initial.goTo(FIRST_PAGE);
    }
    return initial;
  });
  const [position, setPosition] = useState(selection.position);
  const [selectedScope, setSelectedScope] = useState<ListScope>(() => selection.selected);
  const [shapeDecided, setShapeDecided] = useState(false);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [listError, setListError] = useState<string | null>(null);
  const [listStopped, setListStopped] = useState(false);
  const [olderFormat, setOlderFormat] = useState(false);
  const [lookup, setLookup] = useState<
    { publicId: string; sandbox: Sandbox | null; error: string | null; pending: boolean; answered: boolean } | null
  >(null);
  const lookupInFlightRef = useRef<string | null>(null);
  const lookupTargetRef = useRef<string | null>(null);
  const [fragmentMatches, setFragmentMatches] = useState<
    { key: string; sandboxes: Sandbox[]; more: boolean; error: string | null } | null
  >(null);
  const fragmentTargetRef = useRef<string | null>(null);
  const prefixRequestsRef = useRef<PrefixRequests | null>(null);
  if (!prefixRequestsRef.current) prefixRequestsRef.current = new PrefixRequests();
  const prefixRequests = prefixRequestsRef.current;
  const [idMatches, setIdMatches] = useState<
    { key: string; sandboxes: Sandbox[]; more: boolean; error: string | null } | null
  >(null);
  const idTargetRef = useRef<string | null>(null);
  const idRequestsRef = useRef<PrefixRequests | null>(null);
  if (!idRequestsRef.current) idRequestsRef.current = new PrefixRequests();
  const idRequests = idRequestsRef.current;

  const activeTriage = useMemo(
    () => deriveTriage({ statuses: statusFilter, olderThan, nodeFilter, nodeIdFilter }),
    [statusFilter, olderThan, nodeFilter, nodeIdFilter],
  );

  const applyTriagePreset = (preset: TriagePreset) => {
    setStatusFilter(TRIAGE_STATUS_MAP[preset]);
    if (preset === 'stuck') {
      setOlderThan('1h');
      setAgeWindow((current) => normalizeAgeWindowForOlderThan(current, '1h'));
      setNodeFilter('any');
      setNodeIdFilter(null);
    } else if (preset === 'unassigned') {
      setOlderThan('any');
      setNodeFilter('unassigned');
      setNodeIdFilter(null);
    } else {
      setOlderThan('any');
      setNodeFilter('any');
      setNodeIdFilter(null);
    }
  };

  useEffect(() => {
    const params = new URLSearchParams();
    if (idFilter.trim()) params.set('id', idFilter.trim());
    if (templateFilter) params.set('template', templateFilter);
    if (statusFilter.length) params.set('status', statusFilter.join(','));
    if (activeTriage && activeTriage !== 'all') params.set('triage', activeTriage);
    if (userFilter) params.set('user', userFilter);
    if (nodeIdFilter) params.set('node_id', nodeIdFilter);
    else if (nodeFilter !== DEFAULT_NODE_FILTER) params.set('node', nodeFilter);
    if (ageWindow !== DEFAULT_AGE_WINDOW) params.set('age', ageWindow);
    if (olderThan !== 'any') params.set('older', olderThan);
    if (listLimit !== DEFAULT_LIST_LIMIT) params.set('limit', String(listLimit));
    if (pageSize !== parsePageSize(null)) params.set('page_size', String(pageSize));
    if (orgFilter) params.set('org', orgFilter);
    const qs = params.toString();
    const next = qs ? `${pathname}?${qs}` : pathname;
    // The cursor chain belongs to this history entry, not the shareable URL.
    // Consume the previous scroll offset on mount; only a new detail visit sets it.
    const sandboxList: InventoryVisit = { scopeKey: selectedScope.key, position, sampledPage, moreFiltersOpen };
    window.history.replaceState({ ...window.history.state, sandboxList }, '', next);
  }, [
    idFilter, templateFilter, statusFilter, activeTriage, userFilter, nodeFilter, nodeIdFilter, ageWindow,
    olderThan, listLimit, pageSize, orgFilter, pathname, selectedScope.key, position, sampledPage, moreFiltersOpen,
  ]);

  const startRefreshCooldown = () => {
    refreshCooldownRef.current = true;
    setRefreshCooldown(true);
    if (refreshCooldownTimerRef.current) {
      clearTimeout(refreshCooldownTimerRef.current);
    }
    refreshCooldownTimerRef.current = setTimeout(() => {
      refreshCooldownRef.current = false;
      setRefreshCooldown(false);
      refreshCooldownTimerRef.current = null;
    }, REFRESH_CLICK_COOLDOWN_MS);
  };

  const parseUptime = (s: string | null) => {
    if (!s) return 0;
    let secs = 0;
    const d = s.match(/(\d+)d/); if (d) secs += +d[1] * 86400;
    const h = s.match(/(\d+)h/); if (h) secs += +h[1] * 3600;
    const m = s.match(/(\d+)m/); if (m) secs += +m[1] * 60;
    const sec = s.match(/(\d+)s/); if (sec) secs += +sec[1];
    return secs;
  };

  const selectionChanged = () => {
    setSelectedScope(selection.selected);
    setNextCursor(selection.nextCursor());
    setShapeDecided(selection.shapeDecided);
  };

  const stopList = (kept: boolean) => {
    setListStopped(true);
    selectionChanged();
    if (!kept) {
      setSandboxes([]);
      setLoadedScope(null);
    }
  };

  const refresh = async ({
    showLoading = true,
    scope = selection.selected,
  }: { showLoading?: boolean; reconcile?: boolean; scope?: ListScope } = {}) => {
    if (!sameScope(selection.selected, scope)) throw new RefreshSkipped(SCOPE_CHANGED);
    if (showLoading) setLoading(true);
    const result = await selection.load(scope, (sent) => getConsoleSandboxList(listRequestQuery(sent, Date.now())));
    if (result.kind === 'skipped') throw new RefreshSkipped(SCOPE_CHANGED);
    setLoading(false);
    selectionChanged();
    setOlderFormat(showsOlderFormat(result));
    if (result.kind === 'stopped') {
      stopList(result.kept);
      throw new ShownListError(VERSION_CHANGED);
    }
    setListMode(result.scope.mode);
    setPosition(selection.position);
    if (result.kind === 'failed') {
      const err = result.error as { message?: string } | null;
      const text = err?.message || 'failed to refresh sandboxes';
      if (!result.kept) {
        setSandboxes([]);
        setLoadedScope(null);
      }
      setListError(result.kept && result.error instanceof OlderFormatAnswer ? null : text);
      throw new ShownListError(text);
    }
    const data = result.response.sandboxes;
    if (result.response.mode === 'sampled') {
      data.sort((a, b) => parseUptime(b.uptime) - parseUptime(a.uptime) || a.id.localeCompare(b.id));
    }
    setSandboxes(data);
    setLoadedScope(result.scope);
    setListError(null);
    setListGeneration((n) => n + 1);
    markViewRefreshed(sandboxesRefreshKey(result.scope));
  };

  const refreshAndReport = () => {
    void refresh().catch((err: any) => {
      if (!alreadyReported(err)) message.error(err.message || 'failed to refresh sandboxes');
    });
  };

  const maybeRefresh = () => {
    if (loadingRef.current) return;
    if (selection.stopped || document.hidden) return;
    const scope = selection.selected;
    void runLockedViewRefresh(
      sandboxesRefreshKey(scope),
      () => refresh({ showLoading: false, scope }),
      { staleMs: scope.limit > DEFAULT_LIST_LIMIT ? LARGE_LIST_STALE_MS : VIEW_REFRESH_STALE_MS },
    ).catch((err: any) => {
      if (!alreadyReported(err)) console.warn(err.message || err);
    });
  };

  useEffect(() => {
    loadingRef.current = loading;
  }, [loading]);

  const loadNodes = useCallback(() => {
    const requestId = ++nodesRequestRef.current;
    setNodesLoading(true);
    setNodesError(null);
    return adminApi
      .get<AdminNodeResponse[]>('/v1/nodes?include_occupancy=false')
      .then((items) => {
        if (requestId !== nodesRequestRef.current) return;
        setNodes(Array.isArray(items) ? items : []);
        setNodesError(null);
      })
      .catch((err: unknown) => {
        if (requestId !== nodesRequestRef.current) return;
        setNodesError(err instanceof Error && err.message ? err.message : 'Failed to load nodes');
      })
      .finally(() => {
        if (requestId !== nodesRequestRef.current) return;
        setNodesLoading(false);
      });
  }, []);

  useEffect(() => {
    adminApi.get<Organization[]>('/v1/orgs').then(setOrgs).catch(() => setOrgs([]));
    void loadNodes();
    adminApi.get<Template[]>('/v1/templates')
      .then((items) => setAdminTemplateNames(items.map((t) => t.name)))
      .catch(() => setAdminTemplateNames(null));
  }, [loadNodes]);

  const createTargetOrgId = crossOrgCreateTarget(Form.useWatch('org_id', form), authOrg?.id);
  const owner = sandboxOwner({ targetOrgId: createTargetOrgId, loaded: ownerUsers, chosenUserId: Form.useWatch('user_id', form) });

  useEffect(() => {
    if (!createTargetOrgId) return;
    const orgId = createTargetOrgId;
    const controller = new AbortController();
    adminApi.get<User[]>(`/v1/orgs/${orgId}/users`, { signal: controller.signal })
      .then((users) => {
        if (!controller.signal.aborted) setOwnerUsers({ orgId, users, error: null });
      })
      .catch((err: any) => {
        if (!controller.signal.aborted) setOwnerUsers({ orgId, users: null, error: err?.message || 'failed to load users' });
      });
    return () => controller.abort();
  }, [createTargetOrgId, ownerUsersReload]);

  useEffect(() => {
    void refresh().catch((err: any) => {
      if (!alreadyReported(err)) message.error(err.message);
    });
    getPublicPage<PublicTemplate>('/templates?limit=1000').then((items) => {
      const t = items.map(publicTemplateToConsoleTemplate);
      setTemplates(t);
      if (t.length > 0) form.setFieldsValue({ template: t[0].name });
    }).catch((err: any) => message.error(err.message || 'failed to load templates'));
    const interval = setInterval(maybeRefresh, VIEW_REFRESH_INTERVAL_MS);
    return () => clearInterval(interval);
  }, []);

  useEffect(() => {
    const interval = setInterval(() => setNowMs(Date.now()), 60_000);
    return () => clearInterval(interval);
  }, []);

  useEffect(() => () => {
    if (refreshCooldownTimerRef.current) {
      clearTimeout(refreshCooldownTimerRef.current);
    }
  }, []);

  const handleManualRefresh = () => {
    if (refreshCooldownRef.current || manualRefreshing) return;
    startRefreshCooldown();
    setManualRefreshing(true);
    void loadNodes();
    const scope = selection.selected;
    void runLockedViewRefresh(
      sandboxesRefreshKey(scope),
      () => refresh({ showLoading: false, reconcile: true, scope }),
      { force: true },
    ).then((ran) => {
      if (!ran) {
        message.info('Refresh already in progress');
        return;
      }
      message.success('Sandboxes refreshed');
    }).catch((err: any) => {
      if (err instanceof RefreshSkipped) message.info(`Refresh skipped: ${err.message}`);
      else if (!(err instanceof ShownListError)) message.error(err.message);
    }).finally(() => {
      setManualRefreshing(false);
    });
  };

  const copySandboxId = async (sandboxId: string) => {
    if (typeof navigator === 'undefined' || !navigator.clipboard) {
      message.error('Clipboard is unavailable');
      return;
    }
    try {
      await navigator.clipboard.writeText(sandboxId);
      message.success('Copied');
    } catch {
      message.error('Failed to copy sandbox ID');
    }
  };

  const handleCreate = async (values: {
    name?: string;
    org_id?: string;
    user_id?: string;
    template: string;
    snapshots?: boolean;
  }) => {
    if (createSession.submitting) return;
    const targetOrgId = crossOrgCreateTarget(values.org_id, authOrg?.id);
    const ownerNow = sandboxOwner({ targetOrgId, loaded: ownerUsers, chosenUserId: values.user_id });
    if (!canCreateWithOwner(ownerNow)) {
      message.error(sandboxOwnerText(ownerNow) ?? 'Choose the user who owns the sandbox.');
      return;
    }
    if (!createSession.open || createSession.draft === null) {
      createSession.openFresh({ template: values.template, customAutoLifecycle: customCreateAutoLifecycle });
    } else {
      createSession.updateDraft({ template: values.template, customAutoLifecycle: customCreateAutoLifecycle });
    }
    setCreating(true);
    try {
      const payload = {
        name: values.name || null,
        template: values.template,
        runtime: SANDBOX_RUNTIME,
        env: {},
        metadata: {},
        resources: null,
        auto_lifecycle: customCreateAutoLifecycle ?? undefined,
      };
      let outcome: CreateOutcome = { type: 'success', text: 'Sandbox created' };
      const submitted = await createSession.submit(
        () => ownerNow.kind === 'chosen'
          ? createConsoleSandboxForOrg(ownerNow.orgId, ownerNow.user.id, payload)
          : postPublicOperation('/sandboxes', payload),
        async (sandbox) => {
          outcome = await settleAcceptedCreate({
            waitForCreate: values.snapshots
              ? () => targetOrgId
                ? waitForAdminOperation(sandbox.operation_id)
                : waitForPublicOperation(sandbox.operation_id)
              : undefined,
            enableSnapshots: values.snapshots
              ? () => targetOrgId
                ? forceConsoleSandboxAction(sandbox.sandbox_id, 'enable_snapshots')
                : postPublicOperation(`/sandboxes/${sandbox.sandbox_id}:enable_snapshots`)
              : undefined,
            snapshotsOff: isHiddenOperationError,
          });
        },
      );
      if (!submitted.accepted) {
        const err = submitted.error as { message?: string } | null;
        message.error(err?.message || 'Failed to create sandbox');
        return;
      }
      const sandbox = submitted.result;
      form.resetFields();
      form.setFieldsValue({ template: templates[0]?.name });
      setCustomCreateAutoLifecycle(null);
      closeCreateLifecycleModal();
      setCreateModalOpen(false);
      refreshAndReport();
      if (!values.snapshots) {
        void (targetOrgId ? waitForAdminOperation : waitForPublicOperation)(sandbox.operation_id)
          .then(() => refreshAndReport(), (err: unknown) => {
            if (err instanceof OperationFailedError) message.error(createFailureText(err), 10);
            refreshAndReport();
          });
      }
      const sandboxId = sandbox.sandbox_id;
      const copyId = () => {
        void copySandboxId(sandboxId);
      };
      message.open({
        type: outcome.type,
        content: (
          <Space size={6}>
            <span>{outcome.text}</span>
            <Link href={`/dashboard/sandboxes/${sandboxId}`}>
              <code className="space-mono">{sandboxLabelOrId(sandboxId)}</code>
            </Link>
            <Button
              type="text"
              size="small"
              icon={<IconCopy size={13} stroke={1.75} />}
              onClick={copyId}
              aria-label="Copy sandbox ID"
            />
          </Space>
        ),
        duration: 8,
      });
    } catch (err: any) {
      message.error(err.message);
    } finally {
      setCreating(false);
    }
  };

  const openCreateLifecycleModal = () => {
    if (createSession.submitting) return;
    createLifecycleForm.setFieldsValue({
      auto_lifecycle: policyToFormValue(customCreateAutoLifecycle ?? disabledAutoLifecycle()),
    });
    setCreateLifecycleModalOpen(true);
  };

  const closeCreateLifecycleModal = () => {
    setCreateLifecycleModalOpen(false);
    createLifecycleForm.resetFields();
  };

  const handleCreateLifecycleSave = (values: { auto_lifecycle?: unknown }) => {
    const nextPolicy = formValueToPolicy(values.auto_lifecycle as any);
    setCustomCreateAutoLifecycle(nextPolicy);
    createSession.updateDraft({ template: form.getFieldValue('template'), customAutoLifecycle: nextPolicy });
    closeCreateLifecycleModal();
  };

  const handleCreateLifecycleClear = () => {
    setCustomCreateAutoLifecycle(null);
    createSession.updateDraft({ template: form.getFieldValue('template'), customAutoLifecycle: null });
    closeCreateLifecycleModal();
  };

  const openLifecycleModal = (sandbox: Sandbox) => {
    lifecycleForm.setFieldsValue({
      auto_lifecycle: policyToFormValue(sandbox.auto_lifecycle),
    });
    setEditingLifecycleSandbox(sandbox);
  };

  const closeLifecycleModal = () => {
    setEditingLifecycleSandbox(null);
    lifecycleForm.resetFields();
  };

  const handleLifecycleUpdate = async (values: { auto_lifecycle?: unknown }) => {
    if (!editingLifecycleSandbox) return;
    try {
      await updateConsoleSandbox(editingLifecycleSandbox.id, {
        auto_lifecycle: {
          mode: 'set',
          policy: formValueToPolicy(values.auto_lifecycle as any),
        },
      });
      closeLifecycleModal();
      refreshAndReport();
      message.success('Sandbox lifecycle policy update queued');
    } catch (err: any) {
      message.error(err.message || 'failed to update lifecycle policy');
    }
  };

  const handleLifecycleClear = async () => {
    if (!editingLifecycleSandbox) return;
    try {
      await updateConsoleSandbox(editingLifecycleSandbox.id, {
        auto_lifecycle: { mode: 'inherit_template_default' },
      });
      closeLifecycleModal();
      refreshAndReport();
      message.success('Sandbox lifecycle policy reset queued');
    } catch (err: any) {
      message.error(err.message || 'failed to reset lifecycle policy');
    }
  };

  const handleAction = async (id: string, action: SandboxAction) => {
    try {
      const operation = await forceConsoleSandboxAction(id, action);
      message.success(action === 'delete' ? 'Sandbox delete queued' : `Sandbox ${action} queued`);
      await waitForAdminOperation(operation.operation_id);
      message.success(action === 'delete' ? 'Sandbox deleted' : `Sandbox ${action} completed`);
      refreshAndReport();
    } catch (err: any) {
      message.error(err.message);
    }
  };

  const handleToggleSnapshots = async (id: string, enable: boolean) => {
    try {
      await forceConsoleSandboxAction(id, enable ? 'enable_snapshots' : 'disable_snapshots');
      refreshAndReport();
      message.success(`Snapshot ${enable ? 'enable' : 'disable'} queued`);
    } catch (err: any) {
      message.error(err.message || 'failed to update snapshot policy');
    }
  };

  const templatePolicyForSandbox = (sandbox: Sandbox | null) => {
    if (sandbox?.template_network_policy) return sandbox.template_network_policy;
    if (!sandbox?.template) return null;
    return templates.find((template) => template.name === sandbox.template)?.network_policy ?? null;
  };

  const effectiveNetworkPolicy = (sandbox: Sandbox) =>
    sandbox.effective_desired_network_policy ??
    sandbox.network_policy_override ??
    sandbox.network_policy ??
    templatePolicyForSandbox(sandbox);

  const handleNetworkSave = async (sandbox: Sandbox, policy: NetworkPolicyV1) => {
    try {
      await updateConsoleSandbox(sandbox.id, {
        network_policy: { mode: 'set', policy },
      });
      setEditingNetworkSandbox(null);
      refreshAndReport();
      message.success('Sandbox network policy update queued');
    } catch (err: any) {
      message.error(err.message || 'failed to update network policy');
    }
  };

  const handleNetworkClear = async (sandbox: Sandbox) => {
    try {
      await updateConsoleSandbox(sandbox.id, {
        network_policy: { mode: 'inherit_template_default' },
      });
      setEditingNetworkSandbox(null);
      refreshAndReport();
      message.success('Sandbox network policy reset queued');
    } catch (err: any) {
      message.error(err.message || 'failed to reset network policy');
    }
  };

  const paged = listMode === 'paged';
  const listTruncated = !paged && listIsCapped(sandboxes, listLimit);

  const appliedSizesRef = useRef({ pageSize, listLimit });
  useEffect(() => {
    if (appliedInputsRef.current.key === filterInputsKey && appliedSizesRef.current.pageSize === pageSize && appliedSizesRef.current.listLimit === listLimit) {
      return;
    }
    const delay = appliedInputsRef.current.prefix !== filterInputs.prefix ? 300 : 0;
    const timer = setTimeout(() => {
      appliedInputsRef.current = { key: filterInputsKey, prefix: filterInputs.prefix };
      appliedSizesRef.current = { pageSize, listLimit };
      const plan = selection.select({ filters: serverFilters(filterInputs), pageSize, sampleSize: listLimit });
      if (plan === 'unchanged') return;
      setPosition(selection.position);
      selectionChanged();
      if (plan === 'keep') {
        setLoading(false);
        return;
      }
      setListError(null);
      refreshAndReport();
    }, delay);
    return () => clearTimeout(timer);
  }, [filterInputsKey, pageSize, listLimit]);

  const goToPage = (next: PagePosition | null) => {
    if (!selection.goTo(next)) return;
    setPosition(selection.position);
    selectionChanged();
    setListError(null);
    refreshAndReport();
  };

  const filteredSandboxes = useMemo(() => {
    if (query.kind === 'ref') {
      const loaded = sandboxes.filter((s) => matchesSandboxQuery(query, s));
      if (loaded.length > 0) return loaded;
      return lookup?.publicId === query.ref.publicId && lookup.sandbox ? [lookup.sandbox] : [];
    }

    return sandboxes.filter(loadedRowFilter(listMode, {
      matchesSearch: search.kind === 'page' || search.kind === 'fragment' ? (s) => matchesSandboxQuery(search.query, s) : null,
      template: templateFilter,
      statuses: statusSplit.applied,
      statusKey: statusFilterKey,
      userId: userFilter,
      node: nodeFilter,
      nodeId: nodeIdFilter,
      loadedNode: loadedScope?.filters.assigned,
      loadedNodeId: loadedScope?.filters.nodeId,
      createdWithin: ageWindowAge(ageWindow),
      olderThan: olderThanAge(olderThan),
      now: Date.now(),
    }));
  }, [sandboxes, query, search, lookup, listMode, templateFilter, statusSplit, userFilter, nodeFilter, nodeIdFilter, loadedScope, ageWindow, olderThan]);

  const exactLookup = query.kind === 'ref';
  const shownRows = useMemo(
    () => listSections(listMode, filteredSandboxes, exactLookup),
    [listMode, filteredSandboxes, exactLookup],
  );
  const loadedRows = useMemo(() => listSections(listMode, sandboxes, false), [listMode, sandboxes]);
  const nodeReportedAt = nodeReportedPlacement(selectedScope, exactLookup);

  const lookupNeeded =
    query.kind === 'ref' && !loading && !sandboxes.some((s) => matchesSandboxQuery(query, s));
  const lookupId = lookupNeeded && query.kind === 'ref' ? query.ref.publicId : null;
  lookupTargetRef.current = query.kind === 'ref' ? query.ref.publicId : null;

  useEffect(() => {
    if (!lookupId) return;
    if (lookupInFlightRef.current === lookupId) return;
    lookupInFlightRef.current = lookupId;
    setLookup((prev) =>
      prev?.publicId === lookupId
        ? { ...prev, pending: true }
        : { publicId: lookupId, sandbox: null, error: null, pending: true, answered: false },
    );
    getConsoleSandbox(lookupId)
      .then((sandbox) => {
        if (lookupTargetRef.current !== lookupId) return;
        setLookup({ publicId: lookupId, sandbox, error: null, pending: false, answered: true });
      })
      .catch((err: any) => {
        if (lookupTargetRef.current !== lookupId) return;
        const msg = err?.message || 'lookup failed';
        setLookup((prev) => ({
          publicId: lookupId,
          sandbox: err?.status === 404 || prev?.publicId !== lookupId ? null : prev.sandbox,
          error: msg,
          pending: false,
          answered: true,
        }));
      })
      .finally(() => {
        if (lookupInFlightRef.current === lookupId) lookupInFlightRef.current = null;
      });
  }, [lookupId, listGeneration]);

  const lookupPending = lookupId !== null && !(lookup?.publicId === lookupId && lookup.answered);
  const hasCurrentList = sameScope(loadedScope, selectedScope);
  const showResults = exactLookup ? filteredSandboxes.length > 0 : hasCurrentList;
  const showPagination = paged && shapeDecided && !exactLookup;

  const fragmentScope = useMemo(
    () => (search.kind === 'fragment' && shapeDecided ? fragmentSearchScope(selectedScope, search.prefix) : null),
    [search, selectedScope, shapeDecided],
  );
  fragmentTargetRef.current = fragmentScope?.key ?? null;

  useEffect(() => {
    if (!fragmentScope || listStopped) return;
    const scope = fragmentScope;
    const timer = setTimeout(() => {
      const ticket = prefixRequests.begin(scope.key);
      getConsoleSandboxList(listRequestQuery(scope, Date.now()), ticket.signal)
        .then((response) => {
          if (!prefixRequests.applies(ticket, fragmentTargetRef.current)) return;
          const note = selection.noteAnswer('paged', response.mode);
          if (note.kind === 'stopped') return stopList(note.kept);
          if (note.kind === 'undecided') throw new Error('the list has not loaded yet; retrying');
          if (response.mode !== 'paged') throw new OlderFormatAnswer();
          setFragmentMatches({ key: scope.key, sandboxes: response.sandboxes, more: response.nextCursor !== null, error: null });
        })
        .catch((err: any) => {
          if (!prefixRequests.applies(ticket, fragmentTargetRef.current)) return;
          const msg = err?.message || 'search failed';
          setFragmentMatches((prev) =>
            prev?.key === scope.key ? { ...prev, error: msg } : { key: scope.key, sandboxes: [], more: false, error: msg });
        });
    }, 300);
    return () => {
      clearTimeout(timer);
      prefixRequests.cancel();
    };
  }, [fragmentScope?.key, listGeneration, listStopped]);

  const idSearch = search.kind === 'empty' || search.kind === 'ref' ? undefined : search.idSearch;
  const idScope = useMemo(
    () => (idSearch && shapeDecided ? idSearchScope(selectedScope, idSearch) : null),
    [idSearch, selectedScope, shapeDecided],
  );
  idTargetRef.current = idScope?.key ?? null;

  useEffect(() => {
    if (!idScope || listStopped) return;
    const scope = idScope;
    const timer = setTimeout(() => {
      const ticket = idRequests.begin(scope.key);
      getConsoleSandboxList(listRequestQuery(scope, Date.now()), ticket.signal)
        .then((response) => {
          if (!idRequests.applies(ticket, idTargetRef.current)) return;
          const note = selection.noteAnswer('paged', response.mode);
          if (note.kind === 'stopped') return stopList(note.kept);
          if (note.kind === 'undecided') throw new Error('the list has not loaded yet; retrying');
          if (response.mode !== 'paged') throw new OlderFormatAnswer();
          setIdMatches({ key: scope.key, sandboxes: response.sandboxes, more: response.nextCursor !== null, error: null });
        })
        .catch((err: any) => {
          if (!idRequests.applies(ticket, idTargetRef.current)) return;
          if (isSearchUnsupported(err)) {
            setServerSearch(false);
            return;
          }
          const msg = err?.message || 'search failed';
          setIdMatches((prev) =>
            prev?.key === scope.key ? { ...prev, error: msg } : { key: scope.key, sandboxes: [], more: false, error: msg });
        });
    }, 300);
    return () => {
      clearTimeout(timer);
      idRequests.cancel();
    };
  }, [idScope?.key, listGeneration, listStopped]);

  const requestedNodeFilter = useMemo(
    () => ({ node: nodeIdFilter ? ('any' as NodeFilter) : nodeFilter, nodeId: nodeIdFilter }),
    [nodeFilter, nodeIdFilter],
  );
  const fragmentNodeMatches = !fragmentScope || nodeFilterMatches(requestedNodeFilter, {
    node: fragmentScope.filters.assigned,
    nodeId: fragmentScope.filters.nodeId,
  });
  const idNodeMatches = !idScope || nodeFilterMatches(requestedNodeFilter, {
    node: idScope.filters.assigned,
    nodeId: idScope.filters.nodeId,
  });
  const fragmentAnswer = fragmentScope && fragmentNodeMatches && fragmentMatches?.key === fragmentScope.key ? fragmentMatches : null;
  const idAnswer = idScope && idNodeMatches && idMatches?.key === idScope.key ? idMatches : null;
  const beyondPage = fragmentScope || idScope
    ? {
      answered: (!fragmentScope || !!fragmentAnswer) && (!idScope || !!idAnswer),
      more: !!fragmentAnswer?.more || !!idAnswer?.more,
      answers: [fragmentAnswer?.sandboxes ?? [], idAnswer?.sandboxes ?? []],
      errors: [
        fragmentScope && fragmentAnswer?.error
          ? `Could not search names and IDs starting with "${fragmentScope.filters.prefix}": ${fragmentAnswer.error}` : null,
        idScope && idAnswer?.error ? `Could not search IDs ending or starting with "${idSearch}": ${idAnswer.error}` : null,
      ].filter((error): error is string => error !== null),
    }
    : null;
  const fragmentRows = useMemo(
    () => supplementalMatches(beyondPage?.answers ?? [], shownRows.sandboxes),
    [fragmentAnswer, idAnswer, shownRows.sandboxes],
  );
  const fragmentMatched = supplementalMatches(beyondPage?.answers ?? [], []).length;

  // A fragment can change without changing the main list's request scope.
  // Restore immediately when possible, but don't let the browser clamp a
  // lower match's offset to the height of the main page while searches run.
  const pendingScroll = useRef({ top: visit?.scrollY, query: idFilter });
  const searching = paged && !listStopped && beyondPage?.answered === false;
  useLayoutEffect(() => {
    const pending = pendingScroll.current;
    if (pending.top === undefined) return;
    if (idFilter !== pending.query || selectedScope.key !== visit?.scopeKey) {
      pending.top = undefined;
      return;
    }
    if (!hasCurrentList) return;
    if (searching && pending.top > document.documentElement.scrollHeight - window.innerHeight) return;
    window.scrollTo(0, pending.top);
    pending.top = undefined;
  }, [hasCurrentList, idFilter, searching, selectedScope.key, visit]);

  const changeAgeWindow = (value: AgeWindow) => {
    setAgeWindow(value);
    const within = ageWindowMs(value);
    const older = olderThanMs(olderThan);
    if (within !== null && older !== null && older >= within) setOlderThan('any');
  };

  const orgNames = useMemo(() => new Map(orgOptionLabels(orgs).map((option) => [option.value, option.label])), [orgs]);

  const nodeSelectOptions = useMemo(() => {
    const base = [
      { value: 'any', label: 'Node: any' },
      { value: 'assigned', label: 'Node: assigned' },
      { value: 'unassigned', label: 'Node: unassigned' },
    ];
    const sortedNodes = [...nodes].sort((a, b) => (a.name || a.id).localeCompare(b.name || b.id));
    const nodeOpts = sortedNodes.map((n) => ({
      value: n.id,
      label: `Node: ${(n.name || n.id.slice(0, 12)).replace(/\.ec2\.internal$/i, '')}`,
    }));
    if (nodeIdFilter && !sortedNodes.some((n) => n.id === nodeIdFilter)) {
      nodeOpts.unshift({ value: nodeIdFilter, label: `Node: ${nodeIdFilter.slice(0, 12)}` });
    }
    return [...base, ...nodeOpts];
  }, [nodes, nodeIdFilter]);

  const templateOptions = useMemo(() => {
    const options = templateFilterOptions({
      admin: adminTemplateNames ?? null,
      loaded: sandboxes.map((s) => s.template),
      own: templates.map((t) => t.name),
      selected: templateFilter,
      typed: templateSearch,
    });
    return {
      partial: options.partial && adminTemplateNames === null,
      options: [
        ...(options.typed ? [{ value: options.typed, label: `Filter on "${options.typed}"` }] : []),
        ...options.names.map((name) => ({ value: name, label: name })),
      ],
    };
  }, [adminTemplateNames, sandboxes, templates, templateFilter, templateSearch]);

  const statusFilterOptionList = useMemo(
    () => (paged ? [...STORED_LIFECYCLE_FILTER_STATES] : statusFilterOptions(sandboxes.map((s) => s.status)))
      .map((status) => ({ value: status, label: status })),
    [paged, sandboxes],
  );

  const userFilterLabel = useMemo(() => {
    if (!userFilter) return null;
    const row = sandboxes.find((s) => s.user_id === userFilter);
    return row ? sandboxUserLabel(row) : userFilter.slice(0, 8);
  }, [sandboxes, userFilter]);

  const clearFilters = () => {
    setIdFilter('');
    setTemplateFilter(null);
    setStatusFilter([]);
    setUserFilter(null);
    setNodeFilter('any');
    setNodeIdFilter(null);
    setAgeWindow(DEFAULT_AGE_WINDOW);
    setOlderThan('any');
    setOrgFilter(null);
  };

  const filtersActive =
    !!idFilter ||
    !!templateFilter ||
    statusFilter.length > 0 ||
    !!userFilter ||
    nodeFilter !== 'any' ||
    !!nodeIdFilter ||
    ageWindow !== DEFAULT_AGE_WINDOW ||
    olderThan !== 'any' ||
    !!orgFilter;

  const secondaryFilterCount =
    (statusFilter.length > 0 ? 1 : 0) +
    (ageWindow !== DEFAULT_AGE_WINDOW ? 1 : 0) +
    (olderThan !== 'any' ? 1 : 0) +
    (!paged && listLimit !== DEFAULT_LIST_LIMIT ? 1 : 0);

  const buildOverflowMenu = (record: Sandbox): MenuProps => {
    const detail = {
      key: 'open',
      icon: <IconExternalLink size={14} stroke={1.75} />,
      label: (
        <Link href={`/dashboard/sandboxes/${record.id}`} onClick={(e) => e.stopPropagation()}>
          Open sandbox detail
        </Link>
      ),
    };
    // Node-only rows have no managed lifecycle or policy to edit.
    if (record.resource_type !== 'sandbox' || record.status === 'deleted' || record.status === 'deleting') {
      return { items: [detail] };
    }
    const lifecycleConfigured = hasAutoLifecyclePolicy(record.auto_lifecycle);
    const nextAuto = formatNextAutoEvent(record.auto_lifecycle_status);
    const hasNext = nextAuto !== '\u2014' && nextAuto !== '-';
    const effectiveNet = effectiveNetworkPolicy(record);
    const netPolicyLabel = compactNetworkPolicyLabel(effectiveNet);
    const netDesired = record.network_policy_generation;
    const netApplied = record.network_policy_status?.observed_generation;
    const netDesiredSource = record.network_policy_override ? 'override' : 'template';
    const netObservedSource = record.network_policy_status?.observed_source;
    const netSourceMatches = !netObservedSource || netObservedSource === netDesiredSource;
    const netSyncSuffix = !netDesired
      ? null
      : (netApplied === null || netApplied === undefined || netApplied === 0 || !netSourceMatches)
        ? `v${netDesired} pending`
        : netApplied < netDesired
          ? `v${netDesired} pending, node v${netApplied}`
          : netApplied > netDesired
            ? `node v${netApplied}, desired v${netDesired}`
            : `v${netDesired} applied`;
    const snapsOn = !!record.snapshots_enabled_desired;

    return {
      items: [
        {
          key: 'lifecycle',
          icon: <IconClock size={14} stroke={1.75} />,
          label: hasNext
            ? `Auto lifecycle (next: ${nextAuto})`
            : lifecycleConfigured
              ? 'Auto lifecycle policy'
              : 'Set auto lifecycle',
          onClick: ({ domEvent }) => {
            domEvent.stopPropagation();
            openLifecycleModal(record);
          },
        },
        {
          key: 'network',
          icon: <IconNetwork size={14} stroke={1.75} />,
          label: netSyncSuffix
            ? `Network policy (${netPolicyLabel} · ${netSyncSuffix})`
            : `Network policy (${netPolicyLabel})`,
          onClick: ({ domEvent }) => {
            domEvent.stopPropagation();
            setEditingNetworkSandbox(record);
          },
        },
        {
          key: 'snapshots',
          icon: <IconCamera size={14} stroke={1.75} />,
          label: snapsOn ? 'Disable periodic snapshots' : 'Enable periodic snapshots',
          title: snapshotsToggleTitle(record),
          onClick: ({ domEvent }) => {
            domEvent.stopPropagation();
            void handleToggleSnapshots(record.id, !snapsOn);
          },
        },
        { type: 'divider' },
        detail,
      ],
    };
  };

  const rowActions = (record: Sandbox) => (
    <SandboxActions
      key={actionTargetKey(record)}
      record={record}
      menu={buildOverflowMenu(record)}
      onAction={handleAction}
    />
  );

  const columns: ColumnsType<Sandbox> = [
    {
      title: 'ID / Name',
      fixed: 'left',
      dataIndex: 'id',
      width: 148,
      render: (id: string, record) => (
        <div className={styles.stackedCell}>
          <div className={styles.cellPrimaryRow}>
            <Tooltip title={record.name ? `${id} — ${record.name}` : id} trigger={['hover', 'focus']}>
              <Link
                href={`/dashboard/sandboxes/${id}`}
                onClick={(e) => e.stopPropagation()}
                className={`space-table-link ${styles.cellEllipsis}`}
              >
                <code className={styles.monoId}>{sandboxLabelOrId(id)}</code>
              </Link>
            </Tooltip>
            <Tooltip title="Copy sandbox ID" trigger={['hover', 'focus']}>
              <button
                type="button"
                className={styles.copyBtn}
                aria-label="Copy sandbox ID"
                onClick={(e) => {
                  e.stopPropagation();
                  void copySandboxId(id);
                }}
              >
                <IconCopy size={13} stroke={1.75} />
              </button>
            </Tooltip>
          </div>
          {record.name ? (
            <Tooltip title={record.name}>
              <span className={styles.cellSubline}><DistinctLabel value={record.name} /></span>
            </Tooltip>
          ) : null}
        </div>
      ),
    },
    {
      title: 'State',
      dataIndex: 'status',
      width: 124,
      render: (status: string, record) => (
        <div className={styles.badges}>
          {statusPill(status, record.failure_reason)}
          {sandboxResourceTag(record)}
          {encryptedTag(record)}
        </div>
      ),
    },
    {
      title: 'Template',
      dataIndex: 'template',
      width: 116,
      render: (v: string, record) => {
        if (!v) return <span style={{ color: 'var(--fg-tertiary)' }}>-</span>;
        const contentHash = record.content_hash || record.image_hash;
        const showRuntime = !!record.runtime && record.runtime !== SANDBOX_RUNTIME;
        return (
          <div className={styles.cellPrimaryRow}>
            <Tooltip title={contentHash ? templateTooltip(record, v, contentHash) : v}>
              <span
                className={styles.cellEllipsis}
                style={{ cursor: contentHash ? 'help' : undefined }}
              >
                {v}
              </span>
            </Tooltip>
            {showRuntime ? (
              <StatusPill tone="neutral">{record.runtime}</StatusPill>
            ) : null}
          </div>
        );
      },
    },
    {
      title: 'Node',
      width: 134,
      render: (_, record) => sandboxNodeDisplay(record),
    },
    {
      title: 'Org / User',
      dataIndex: 'org_id',
      width: 120,
      render: (orgId: string | null, record) => {
        const orgName = orgId ? (orgNames.get(orgId) ?? orgId) : null;
        const userId = record.user_id;
        const userLabel = userId ? sandboxUserLabel(record) : (record.user || null);
        if (!orgName && !userLabel) return <span style={{ color: 'var(--fg-tertiary)' }}>-</span>;
        return (
          <div className={styles.stackedCell}>
            {orgName && orgId ? (
              <Tooltip title={orgName} trigger={['hover', 'focus']}>
                <Link
                  href={`/dashboard/orgs/${orgId}`}
                  onClick={(e) => e.stopPropagation()}
                  className={`space-table-link ${styles.cellEllipsis} ${styles.metaLink}`}
                >
                  {orgName}
                </Link>
              </Tooltip>
            ) : (
              <span className={styles.cellEllipsis} style={{ fontSize: 'var(--type-caption)', color: 'var(--fg-tertiary)' }}>-</span>
            )}
            {userId && userLabel ? (
              <Tooltip title={`Filter by ${userLabel} (${userId})`} trigger={['hover', 'focus']}>
                <button
                  type="button"
                  className={`${styles.cellSubline} ${styles.metaFilter}`}
                  onClick={(event) => {
                    event.stopPropagation();
                    setUserFilter(userId);
                  }}
                >
                  {userLabel}
                </button>
              </Tooltip>
            ) : userLabel ? (
              <Tooltip title={userLabel}>
                <span className={styles.cellSubline}>{userLabel}</span>
              </Tooltip>
            ) : null}
          </div>
        );
      },
    },
    {
      title: 'Disk',
      dataIndex: 'disk_usage_bytes',
      width: 86,
      render: (v: number | null) => (
        <span className="space-tabular">
          {formatBytes(v)}
        </span>
      ),
    },
    {
      title: 'Age',
      dataIndex: 'age',
      width: 68,
      render: (v: string) => (
        <span className="space-tabular">
          {v || '-'}
        </span>
      ),
    },
    {
      title: 'Activity',
      width: 72,
      render: (_, record) => activityTimeCell(record, nowMs),
    },
    {
      title: 'Actions',
      fixed: 'right',
      width: 82,
      render: (_, record) => rowActions(record),
    },
  ];

  return (
    <div
      className={styles.inventory}
      onClickCapture={(event) => {
        if (event.button !== 0 || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
        if (!(event.target instanceof Element) || !event.target.closest('a[href^="/dashboard/sandboxes/"]:not([target])')) return;
        const state = window.history.state;
        if (!state?.sandboxList) return;
        window.history.replaceState({ ...state, sandboxList: { ...state.sandboxList, scrollY: window.scrollY } }, '');
      }}
    >
      <PageHeader
        title="Sandboxes"
        subtitle="Inspect active workloads, quarantine queues, and sandbox lifecycle controls"
        actions={(
          <>
            <Button
              type="primary"
              icon={<IconPlus size={16} stroke={1.75} />}
              onClick={openCreateModal}
            >
              Create sandbox
            </Button>
            <Tooltip title="Refresh sandboxes">
              <button
                type="button"
                className="space-icon-circle-btn"
                onClick={handleManualRefresh}
                disabled={refreshCooldown || listStopped || manualRefreshing}
                aria-label="Refresh sandboxes"
              >
                <IconRefresh
                  size={16}
                  stroke={1.75}
                  className={manualRefreshing ? styles.spinIcon : undefined}
                />
              </button>
            </Tooltip>
          </>
        )}
      />

      <div className="space-triage-tabs" role="group" aria-label="Server-filtered triage lenses">
        {TRIAGE_LENS_OPTIONS.map((preset) => (
          <button
            key={preset.key}
            type="button"
            title={preset.title}
            aria-pressed={activeTriage === preset.key}
            className="space-triage-pill"
            data-active={activeTriage === preset.key ? 'true' : 'false'}
            onClick={() => applyTriagePreset(preset.key)}
          >
            <span>{preset.label}</span>
          </button>
        ))}
      </div>

      <div className="space-filter-bar">
        <div className={styles.filterPrimaryRow}>
          <span className={styles.filterGroup} style={{ maxWidth: '100%', minWidth: 0 }}>
            <Input
              allowClear
              prefix={<IconSearch size={15} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} />}
              placeholder={!paged ? 'ID, pod name or name' : serverSearch ? 'Search ID, prefix, or name' : 'Search name prefix or ID'}
              value={idFilter}
              onChange={(e) => setIdFilter(e.target.value)}
              style={{ width: 270, maxWidth: '100%', minWidth: 0 }}
              aria-label="Search sandboxes"
            />
            {paged && serverSearch ? (
              <FilterHelp label="About the search">A name or ID prefix is searched on the server as typed. Names match case-sensitively; an ID prefix starts with sbx_ or is a dashed UUID start, and its hex matches in either case. Hex digits and dashes alone, such as the ID column's label or a name like e2e-1, are matched two ways: anywhere in the IDs and names of this page, ignoring case, and on the server as the start of any name or ID, listed after this page. When the text is also an ID's hex digits (4 to 32, once dashes and a leading sbx_ are left out), the server is also searched for IDs that end with them, such as the ID column's label, and, from 8 digits, IDs that start with them; those matches are listed after this page too. A full ID or pod name is looked up directly.</FilterHelp>
            ) : paged ? (
              <FilterHelp label="About the search">A name or ID prefix is searched on the server as typed. Names match case-sensitively; an ID prefix starts with sbx_ or is a dashed UUID start, and its hex matches in either case. Hex digits and dashes alone, such as the ID column's label or a name like e2e-1, are matched two ways: anywhere in the IDs and names of this page, ignoring case, and on the server as the start of any name or ID, listed after this page. A full ID or pod name is looked up directly.</FilterHelp>
            ) : null}
          </span>

          <span className={styles.filterGroup} style={{ maxWidth: '100%', minWidth: 0 }}>
            <Select
              placeholder={templateOptions.partial ? 'Template (partial)' : 'Template'}
              value={templateFilter ?? undefined}
              onChange={(value) => {
                setTemplateFilter((value as string | undefined) ?? null);
                setTemplateSearch('');
              }}
              options={templateOptions.options}
              allowClear
              showSearch={{ optionFilterProp: 'label', onSearch: setTemplateSearch }}
              style={{ width: 165, maxWidth: '100%', minWidth: 0 }}
              aria-label="Template"
            />
            {templateOptions.partial ? (
              <FilterHelp label="About the template list">The admin template list could not be read, so these are only the templates of the loaded rows and of your organization. Type a template name to filter on another.</FilterHelp>
            ) : null}
          </span>

          <Select
            allowClear
            placeholder="Organization"
            value={orgFilter ?? undefined}
            onChange={(value) => setOrgFilter(value ?? null)}
            options={orgOptionLabels(orgs)}
            showSearch={{ optionFilterProp: 'label' }}
            style={{ width: 185, maxWidth: '100%', minWidth: 0 }}
            aria-label="Organization"
          />

          <Select
            value={nodeIdFilter ?? nodeFilter}
            onChange={(value) => {
              if (value === 'any' || value === 'assigned' || value === 'unassigned') {
                setNodeIdFilter(null);
                setNodeFilter(value);
              } else {
                setNodeIdFilter(value);
                setNodeFilter('any');
              }
            }}
            options={nodeSelectOptions}
            loading={nodesLoading}
            status={nodesError ? 'error' : undefined}
            showSearch={{ optionFilterProp: 'label' }}
            style={{ width: 195, maxWidth: '100%', minWidth: 0 }}
            aria-label="Node"
          />

          {nodesError ? (
            <span
              role="alert"
              style={{ display: 'inline-flex', alignItems: 'center', gap: 4, fontSize: 'var(--type-caption)', color: 'var(--negative-fg)' }}
              title={nodesError}
            >
              <span>Nodes unavailable</span>
              <Button
                type="link"
                size="small"
                style={{ padding: 0, height: 'auto', fontSize: 'var(--type-caption)' }}
                onClick={() => void loadNodes()}
              >
                Retry
              </Button>
            </span>
          ) : null}

          <Button
            icon={<IconAdjustmentsHorizontal size={15} stroke={1.75} />}
            aria-expanded={moreFiltersOpen}
            onClick={() => setMoreFiltersOpen((open) => !open)}
          >
            More filters{secondaryFilterCount > 0 ? ` (${secondaryFilterCount})` : ''}
          </Button>

          {userFilter ? (
            <Tag closable onClose={() => setUserFilter(null)} style={{ marginInlineEnd: 0 }}>
              User: {userFilterLabel}
            </Tag>
          ) : null}

          {filtersActive ? (
            <Button type="link" size="small" onClick={clearFilters}>
              Reset
            </Button>
          ) : null}

          <span className={styles.filterCount}>
            {!showResults ? (loading || lookupPending ? 'Loading…' : null) : exactLookup ? '1 match' : paged
              ? `${shownRows.sandboxes.length === loadedRows.sandboxes.length ? '' : `${shownRows.sandboxes.length} / `}${loadedRows.sandboxes.length} on page ${position.index + 1}`
              : `${filteredSandboxes.length} / ${sandboxes.length}${listTruncated ? '+' : ''}`}
          </span>
        </div>

        {moreFiltersOpen ? (
          <div className={styles.filterSecondaryRow}>
            <span className={styles.filterGroup} style={{ maxWidth: '100%', minWidth: 0 }}>
              <Select
                mode="multiple"
                placeholder={paged ? 'Stored lifecycle' : 'Status'}
                value={statusSplit.applied}
                onChange={(value) => setStatusFilter((current) => chooseAppliedStatuses(paged, current, value as string[]))}
                options={statusFilterOptionList}
                allowClear
                style={{ width: 220, maxWidth: '100%', minWidth: 0 }}
                maxTagCount="responsive"
                aria-label={paged ? 'Stored lifecycle' : 'Status'}
              />
              {paged ? (
                <FilterHelp label="About the lifecycle filter">Matches the lifecycle the control plane stores for each sandbox, not the State column, which shows what the sandbox's node reports. A sandbox can match one lifecycle and show another state.</FilterHelp>
              ) : null}
            </span>

            {statusSplit.notApplied.length ? (
              <Tooltip title="The list filters on the lifecycle the control plane stores, and these are not stored lifecycles, so they are not applied.">
                <Tag color="warning" closable onClose={() => setStatusFilter(statusSplit.applied)} style={{ marginInlineEnd: 0 }}>
                  Not applied: {statusSplit.notApplied.join(', ')}
                </Tag>
              </Tooltip>
            ) : null}

            <Select
              value={ageWindow}
              onChange={(value) => changeAgeWindow(value as AgeWindow)}
              options={AGE_WINDOW_OPTIONS.map((opt) => ({ value: opt.value, label: opt.label }))}
              style={{ width: 150, maxWidth: '100%', minWidth: 0 }}
              aria-label="Created within"
            />

            <Select
              value={olderThan}
              onChange={(value) => setOlderThan(value as OlderThan)}
              options={OLDER_THAN_OPTIONS.map((opt) => {
                const within = ageWindowMs(ageWindow);
                return {
                  value: opt.value,
                  label: opt.label,
                  disabled: opt.ms !== null && within !== null && opt.ms >= within,
                };
              })}
              style={{ width: 170, maxWidth: '100%', minWidth: 0 }}
              aria-label="Created before"
            />

            {paged ? null : (
              <Select
                value={listLimit}
                onChange={setListLimit}
                options={Array.from(new Set([...LIST_LIMIT_OPTIONS, listLimit]))
                  .sort((a, b) => a - b)
                  .map((value) => ({ value, label: `Load newest ${value}` }))}
                style={{ width: 170, maxWidth: '100%', minWidth: 0 }}
                aria-label="Number of sandboxes to load"
              />
            )}
          </div>
        ) : null}
      </div>

      {query.kind === 'ref' && lookupNeeded && lookup?.publicId === query.ref.publicId ? (
        lookup.sandbox ? (
          <Alert
            type="info"
            showIcon
            style={{ marginBottom: 12 }}
            title={`Found ${query.ref.publicId} by direct lookup. ${lookupScopeText(lookup.sandbox, orgFilter, (oid) => orgNames.get(oid), paged ? null : listLimit)}`}
            description={lookup.error ? `The last refresh of this row failed: ${lookup.error}` : undefined}
          />
        ) : lookup.error ? (
          <Alert type="warning" showIcon style={{ marginBottom: 12 }} title={`${query.ref.publicId}: ${lookup.error}`} />
        ) : null
      ) : listTruncated ? (
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 12 }}
          title={`Showing the newest ${listLimit} sandboxes${orgFilter ? ` of ${orgNames.get(orgFilter) ?? orgFilter}` : ''}. Filters apply to these rows only; enter a full sandbox ID or pod name to look up any sandbox.`}
        />
      ) : null}

      {linkNoticeOpen ? (
        <Alert
          type="warning"
          showIcon
          closable
          onClose={() => setLinkNoticeOpen(false)}
          style={{ marginBottom: 12 }}
          title={`Left out of this link's filters: ${link.ignored.map((entry) => `${entry.param}=${entry.value} (${entry.reason})`).join('; ')}.`}
        />
      ) : null}

      {paged && search.kind === 'fragment' ? (
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 12 }}
          title={`"${idFilter.trim()}" matches IDs and names anywhere within page ${position.index + 1}, ignoring case, in the table below. ${search.idSearch ? 'Names and IDs that start with it, and IDs that end with it, are' : 'Names and IDs that start with it are'} searched across the whole list and listed after this page; paste the full ID to look it up.`}
        />
      ) : paged && search.kind === 'page' ? (
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 12 }}
          title={`"${idFilter.trim()}" matches IDs and names within this page, ignoring case; paste the full ID to look it up.`}
        />
      ) : null}

      {listStopped ? (
        <Alert
          type="warning"
          showIcon
          style={{ marginBottom: 12 }}
          title="The API changed version while this page was open. Reload to continue."
          action={<Button size="small" onClick={() => window.location.reload()}>Reload</Button>}
        />
      ) : listError ? (
        <Alert
          type="error"
          showIcon
          style={{ marginBottom: 12 }}
          title={`${paged ? `Could not load page ${position.index + 1} of the sandboxes` : `Could not load the newest ${listLimit} sandboxes`}${orgFilter ? ` of ${orgNames.get(orgFilter) ?? orgFilter}` : ''}: ${listError}`}
          description={hasCurrentList && !exactLookup ? 'Showing the last successful result. It may be out of date.' : undefined}
          action={<Button size="small" onClick={refreshAndReport}>Retry</Button>}
        />
      ) : olderFormat ? (
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 12 }}
          title={paged
            ? 'The API answered in an older format; retrying, and keeping the rows on screen.'
            : 'The API answered in an older format; retrying the switch to pages, and keeping the sample on screen.'}
        />
      ) : null}

      {(showResults || showPagination) && <SectionPanel noPadding>
        {showResults && (() => {
          const sampledPageCount = Math.max(1, Math.ceil(shownRows.sandboxes.length / sampledPage.pageSize));
          const effectiveSampledPage = Math.min(sampledPage.current, sampledPageCount);
          const mobileSandboxes = paged
            ? shownRows.sandboxes
            : shownRows.sandboxes.slice(
              (effectiveSampledPage - 1) * sampledPage.pageSize,
              effectiveSampledPage * sampledPage.pageSize,
            );
          const sampledPagination = {
            ...tablePagination('sandboxes', sampledPage.pageSize),
            current: effectiveSampledPage,
            pageSize: sampledPage.pageSize,
            onChange: (current: number, nextPageSize: number) => {
              setSampledPage({ current, pageSize: nextPageSize });
            },
          };

          return (
            <>
              <div className="space-desktop-only">
                <Table
                  key={listMode}
                  columns={columns}
                  dataSource={shownRows.sandboxes}
                  rowKey="id"
                  loading={loading || lookupPending}
                  size="small"
                  className="compact-table space-pinned-inventory"
                  pagination={paged ? false : sampledPagination}
                  scroll={{ x: INVENTORY_WIDTH + EXPAND_WIDTH }}
                  expandable={{
                    fixed: true,
                    showExpandColumn: true,
                    columnWidth: EXPAND_WIDTH,
                    expandRowByClick: false,
                    expandIcon: ({ expanded, onExpand, record, expandable }) => {
                      if (!expandable) {
                        return <span style={{ display: 'inline-block', width: 26 }} aria-hidden="true" />;
                      }
                      return (
                        <Tooltip title={expanded ? 'Hide snapshots' : 'Show snapshots'} trigger={['hover', 'focus']}>
                          <button
                            type="button"
                            className={styles.expandBtn}
                            aria-label={expanded ? 'Hide snapshots' : 'Show snapshots'}
                            aria-expanded={expanded}
                            onClick={(e) => {
                              e.stopPropagation();
                              onExpand(record, e);
                            }}
                          >
                            {expanded ? <IconChevronDown size={15} stroke={1.75} /> : <IconChevronRight size={15} stroke={1.75} />}
                          </button>
                        </Tooltip>
                      );
                    },
                    expandedRowRender: (record, _index, _indent, expanded) => (expanded
                      ? <SnapshotsPanel sandboxId={record.id} ownOrg={isOwnOrg(authOrg?.id, record.org_id)} />
                      : null),
                    rowExpandable: snapshotsPanelAvailable,
                  }}
                />
              </div>

              <div className="space-mobile-only">
                {(loading || lookupPending) && mobileSandboxes.length > 0 ? (
                  <div style={{ padding: '8px 16px', fontSize: 'var(--type-caption)', color: 'var(--fg-tertiary)', borderBottom: '1px solid var(--border-soft)' }}>
                    Refreshing sandboxes...
                  </div>
                ) : null}
                <div className="space-mobile-list">
                  {mobileSandboxes.length === 0 ? (
                    <div style={{ padding: '24px 16px', textAlign: 'center', color: 'var(--fg-secondary)', fontSize: 'var(--type-compact)' }}>
                      {loading || lookupPending ? 'Loading sandboxes...' : 'No sandboxes found'}
                    </div>
                  ) : (
                    mobileSandboxes.map((record) => {
                      const userId = record.user_id;
                      const userLabel = userId ? sandboxUserLabel(record) : (record.user || null);
                      const orgId = record.org_id || null;
                      const orgLabel = orgId ? (orgNames.get(orgId) ?? orgId) : null;
                      return (
                        <div key={record.id} className="space-mobile-row">
                          <div className="space-mobile-row-head">
                            <div style={{ minWidth: 0, display: 'flex', flexDirection: 'column', gap: 2 }}>
                              <div style={{ display: 'inline-flex', alignItems: 'center', gap: 4, minWidth: 0 }}>
                                <Link
                                  href={`/dashboard/sandboxes/${record.id}`}
                                  style={{ fontWeight: 500, textDecoration: 'none', minWidth: 0, overflowWrap: 'anywhere' }}
                                >
                                  <code className="space-mono" style={{ fontSize: 'var(--type-compact)' }}>
                                    {sandboxLabelOrId(record.id)}
                                  </code>
                                </Link>
                                <Button
                                  type="text"
                                  size="small"
                                  icon={<IconCopy size={13} stroke={1.75} />}
                                  aria-label="Copy sandbox ID"
                                  style={{ width: 44, height: 44, flexShrink: 0 }}
                                  onClick={(e) => {
                                    e.stopPropagation();
                                    void copySandboxId(record.id);
                                  }}
                                />
                              </div>
                              {record.name ? (
                                <span
                                  style={{
                                    fontSize: 'var(--type-compact)',
                                    color: 'var(--fg-secondary)',
                                    overflowWrap: 'anywhere',
                                    lineHeight: 1.3,
                                  }}
                                >
                                  {record.name}
                                </span>
                              ) : null}
                            </div>
                            <div
                              style={{
                                display: 'flex',
                                alignItems: 'center',
                                gap: 4,
                                flexWrap: 'wrap',
                                justifyContent: 'flex-end',
                                flexShrink: 0,
                              }}
                            >
                              {sandboxResourceTag(record)}
                              {statusPill(record.status, record.failure_reason)}
                              {encryptedTag(record)}
                            </div>
                          </div>
                          <div
                            style={{
                              fontSize: 'var(--type-compact)',
                              color: 'var(--fg-primary)',
                              overflowWrap: 'anywhere',
                              wordBreak: 'break-word',
                              lineHeight: 1.35,
                            }}
                          >
                            {record.template || '-'}
                          </div>
                          <div className="space-mobile-row-meta">
                            {orgLabel ? <span>{orgLabel}</span> : null}
                            {record.active_node ? sandboxNodeDisplay(record) : null}
                            {userId && userLabel ? (
                              <Tooltip title={`Filter by ${userLabel} (${userId})`} trigger={['hover', 'focus']}>
                                <button
                                  type="button"
                                  className={styles.metaFilter}
                                  onClick={(e) => {
                                    e.stopPropagation();
                                    setUserFilter(userId);
                                  }}
                                >
                                  {userLabel}
                                </button>
                              </Tooltip>
                            ) : userLabel ? (
                              <span>{userLabel}</span>
                            ) : null}
                            {record.runtime ? <span>{record.runtime}</span> : null}
                            <span className="space-tabular">{formatBytes(record.disk_usage_bytes)}</span>
                            <span className="space-tabular">{record.age || '-'}</span>
                            {snapshotsPanelAvailable(record) ? (
                              <Link className={styles.metaLink} href={`/dashboard/sandboxes/${record.id}?tab=snapshots`}>Snapshots</Link>
                            ) : null}
                          </div>
                          <div
                            style={{
                              display: 'flex',
                              alignItems: 'center',
                              justifyContent: 'flex-end',
                              gap: 4,
                              paddingTop: 6,
                              borderTop: '1px solid var(--border-soft)',
                            }}
                            onClick={(e) => e.stopPropagation()}
                          >
                            {rowActions(record)}
                          </div>
                        </div>
                      );
                    })
                  )}
                </div>
                {!paged && shownRows.sandboxes.length > 0 ? (
                  <div className={styles.paginationBar}>
                    <Pagination
                      simple
                      size="small"
                      current={effectiveSampledPage}
                      pageSize={sampledPage.pageSize}
                      total={shownRows.sandboxes.length}
                      onChange={(current, nextPageSize) => {
                        setSampledPage({ current, pageSize: nextPageSize ?? sampledPage.pageSize });
                      }}
                    />
                  </div>
                ) : null}
              </div>
            </>
          );
        })()}

        {showPagination ? (
          <div className={styles.paginationBar}>
            <Text type="secondary" className="space-tabular" style={{ fontSize: 'var(--type-caption)' }}>
              Page {position.index + 1}, newest first
            </Text>
            <div className={styles.paginationControls}>
              <Button
                size="small"
                icon={<IconChevronLeft size={14} stroke={1.75} />}
                disabled={loading || listStopped || position.index === 0}
                onClick={() => goToPage(selection.previousPosition())}
              >
                Previous
              </Button>
              <Button
                size="small"
                icon={<IconChevronRight size={14} stroke={1.75} />}
                iconPlacement="end"
                disabled={loading || listStopped || !nextCursor}
                onClick={() => goToPage(selection.nextPosition())}
              >
                Next
              </Button>
              <Select
                size="small"
                value={pageSize}
                onChange={setPageSize}
                options={PAGE_SIZE_OPTIONS.map((value) => ({ value, label: `${value} / page` }))}
                style={{ width: 112 }}
                aria-label="Sandboxes per page"
              />
            </div>
          </div>
        ) : null}
      </SectionPanel>}

      {paged && !listStopped && beyondPage
        && !(beyondPage.answered && beyondPage.errors.length === 0 && fragmentRows.length === 0 && !beyondPage.more) ? (
        <div className={styles.sectionGap}>
          <SectionPanel
            title={`More matches beyond this page${beyondPage.answered && fragmentRows.length > 0 ? ` (${fragmentRows.length}${beyondPage.more ? '+' : ''})` : ''}`}
            subtitle={`${beyondPageSearched(fragmentScope?.filters.prefix ?? null, idSearch ?? null)}${beyondPage.more && fragmentRows.length > 0 ? ` Showing the first ${fragmentMatched}, newest first; type more of the name or ID to narrow them.` : ''}`}
            noPadding
          >
            {beyondPage.errors.length > 0 ? (
              <div style={{ padding: '12px 16px 0' }}>
                {beyondPage.errors.map((error) => (
                  <Alert key={error} type="warning" showIcon style={{ marginBottom: 8 }} title={error} />
                ))}
              </div>
            ) : null}
            {beyondPage.answered && beyondPage.more && fragmentRows.length === 0 ? (
              <div style={{ padding: '14px 18px' }}>
                <Text>
                  {`${fragmentMatched === 1 ? 'The first match is' : `All of the first ${fragmentMatched} matches are`} on this page; type more of the name or ID to find older ones.`}
                </Text>
              </div>
            ) : (
              <Table
                columns={stackColumns(columns)}
                dataSource={fragmentRows}
                rowKey="id"
                loading={!beyondPage.answered}
                size="small"
                className="compact-table space-stacked-table"
                pagination={false}
                scroll={{ x: INVENTORY_WIDTH }}
              />
            )}
          </SectionPanel>
        </div>
      ) : null}

      {paged && nodeReportedAt === 'here' && loadedRows.nodeReported.length > 0 ? (
        <div className={styles.sectionGap}>
          <SectionPanel
            title={`Reported by nodes, with no database row (${shownRows.nodeReported.length === loadedRows.nodeReported.length ? '' : `${shownRows.nodeReported.length} / `}${loadedRows.nodeReported.length})`}
            subtitle="Warm-pool slots and observed-local sandboxes. They belong to no organization and are listed here, on the first page of the list with no filter set; any filter leaves them out."
            noPadding
          >
            <Table
              columns={stackColumns(columns)}
              dataSource={shownRows.nodeReported}
              rowKey="id"
              loading={loading}
              size="small"
              className="compact-table space-stacked-table"
              pagination={tablePagination('node-reported rows')}
              scroll={{ x: INVENTORY_WIDTH }}
            />
          </SectionPanel>
        </div>
      ) : paged && (nodeReportedAt === 'filtered' || nodeReportedAt === 'first-page') ? (
        <Text type="secondary" style={{ display: 'block', fontSize: 'var(--type-caption)', marginTop: 10 }}>
          {nodeReportedAt === 'filtered'
            ? 'Filters leave out the warm-pool slots and other rows nodes report without a database row; they are listed on the first page with no filter set.'
            : 'The warm-pool slots and other rows nodes report without a database row are listed on the first page.'}
        </Text>
      ) : null}

      <Modal
        title="Create sandbox"
        open={createModalOpen}
        closable={!creating}
        maskClosable={!creating}
        keyboard={!creating}
        onCancel={closeCreateModal}
        footer={[
          <Button key="cancel" disabled={creating} onClick={closeCreateModal}>Cancel</Button>,
          <Button
            key="create"
            type="primary"
            icon={<IconPlus size={15} stroke={1.75} />}
            loading={creating}
            disabled={!canCreateWithOwner(owner)}
            onClick={() => form.submit()}
          >
            Create sandbox
          </Button>,
        ]}
        width={540}
      >
        <Form
          form={form}
          layout="vertical"
          onFinish={handleCreate}
          onValuesChange={(changed) => {
            if ('org_id' in changed) form.setFieldValue('user_id', undefined);
          }}
        >
          {orgs.length > 1 && (
            <Form.Item name="org_id" label="Organization">
              <Select
                placeholder="Mine (default)"
                allowClear
                options={orgs.map((org) => ({
                  label: authOrg && org.id === authOrg.id ? `${org.name} (mine)` : org.name,
                  value: org.id,
                }))}
              />
            </Form.Item>
          )}
          {createTargetOrgId && (
            <>
              <Form.Item
                name="user_id"
                label="Owner"
                rules={[{ required: true, message: 'Choose the owner' }]}
              >
                <Select
                  aria-label="Owner"
                  placeholder="Choose a user"
                  showSearch={{ optionFilterProp: 'label' }}
                  loading={owner.kind === 'loading'}
                  status={owner.kind === 'failed' ? 'error' : undefined}
                  options={owner.kind === 'chosen' || owner.kind === 'unchosen'
                    ? owner.users.map((user) => ({ label: ownerOptionLabel(user), value: user.id }))
                    : []}
                />
              </Form.Item>
              {sandboxOwnerText(owner) ? (
                <div style={{ marginTop: -12, marginBottom: 12 }}>
                  <Text type={owner.kind === 'failed' || owner.kind === 'no-users' ? 'danger' : 'secondary'} style={{ fontSize: 'var(--type-caption)' }}>
                    {sandboxOwnerText(owner)}
                    {owner.kind === 'failed' ? (
                      <Button
                        type="link"
                        size="small"
                        onClick={() => {
                          setOwnerUsers(null);
                          setOwnerUsersReload((value) => value + 1);
                        }}
                      >
                        Retry
                      </Button>
                    ) : null}
                  </Text>
                </div>
              ) : null}
            </>
          )}
          <Form.Item name="name" label="Name (optional)">
            <Input placeholder="e.g. eval-runner-01" />
          </Form.Item>
          <Form.Item name="template" label="Template" rules={[{ required: true, message: 'Select a template' }]}>
            <Select placeholder="Select a template" showSearch>
              {templates.map((t) => (
                <Select.Option key={t.name} value={t.name}>{t.name}</Select.Option>
              ))}
            </Select>
          </Form.Item>
          <Form.Item name="snapshots" valuePropName="checked">
            <Checkbox>Enable periodic snapshots</Checkbox>
          </Form.Item>
          <Space size={8} wrap>
            <Button size="small" disabled={creating} onClick={openCreateLifecycleModal}>
              {customCreateAutoLifecycle ? 'Manage auto lifecycle' : 'Custom auto lifecycle'}
            </Button>
            {customCreateAutoLifecycle ? (
              <Button type="text" size="small" danger disabled={creating} onClick={() => setCustomCreateAutoLifecycle(null)}>
                Clear
              </Button>
            ) : null}
          </Space>
        </Form>
      </Modal>

      <Modal
        title="Custom Auto Lifecycle"
        open={createLifecycleModalOpen}
        onCancel={closeCreateLifecycleModal}
        footer={[
          <Button key="clear" danger disabled={creating} onClick={handleCreateLifecycleClear}>Clear</Button>,
          <Button key="cancel" onClick={closeCreateLifecycleModal}>Cancel</Button>,
          <Button key="save" type="primary" disabled={creating} onClick={() => createLifecycleForm.submit()}>Save</Button>,
        ]}
        destroyOnHidden
        width={760}
      >
        <Form form={createLifecycleForm} layout="vertical" onFinish={handleCreateLifecycleSave}>
          <AutoLifecycleEditor prefix={['auto_lifecycle']} />
        </Form>
      </Modal>

      {editingNetworkSandbox ? (
        <NetworkPolicyDesigner
          open={!!editingNetworkSandbox}
          targetKind="sandbox"
          targetName={editingNetworkSandbox.id}
          templateName={editingNetworkSandbox.template}
          policy={editingNetworkSandbox.network_policy_override}
          templatePolicy={templatePolicyForSandbox(editingNetworkSandbox)}
          onClose={() => setEditingNetworkSandbox(null)}
          onSave={(policy) => handleNetworkSave(editingNetworkSandbox, policy)}
          onClear={() => handleNetworkClear(editingNetworkSandbox)}
        />
      ) : null}

      <Modal
        title={editingLifecycleSandbox ? `Auto Lifecycle: ${sandboxLabelOrId(editingLifecycleSandbox.id)}` : 'Auto Lifecycle'}
        open={!!editingLifecycleSandbox}
        onCancel={closeLifecycleModal}
        footer={[
          editingLifecycleSandbox && (
            <ConfirmAction
              key={editingLifecycleSandbox.id}
              title={`Clear auto lifecycle for sandbox ${editingLifecycleSandbox.id}?`}
              okText="Clear"
              okType="danger"
              onConfirm={handleLifecycleClear}
            >
              <Button danger>Clear</Button>
            </ConfirmAction>
          ),
          <Button key="cancel" onClick={closeLifecycleModal}>Cancel</Button>,
          <Button key="save" type="primary" onClick={() => lifecycleForm.submit()}>Save</Button>,
        ]}
        destroyOnHidden
        width={760}
      >
        <Form form={lifecycleForm} layout="vertical" onFinish={handleLifecycleUpdate}>
          <AutoLifecycleEditor prefix={['auto_lifecycle']} />
        </Form>
      </Modal>
    </div>
  );
}

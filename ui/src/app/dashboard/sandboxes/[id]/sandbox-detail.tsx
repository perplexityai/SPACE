import { useEffect, useMemo, useRef, useState } from 'react';
import { Link, useLocation, useParams } from 'wouter';
import { CONSOLE_BRAND } from '@/lib/brand-config';
import {
  Alert,
  App,
  Button,
  Descriptions,
  Input,
  Popconfirm,
  Space,
  Table,
  Tabs,
  Tooltip,
  Typography,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import type { Terminal as XtermTerminal } from '@xterm/xterm';
import type { FitAddon } from '@xterm/addon-fit';
import '@xterm/xterm/css/xterm.css';
import {
  IconAlertTriangle,
  IconArrowLeft,
  IconBolt,
  IconCamera,
  IconClock,
  IconCode,
  IconCopy,
  IconDeviceFloppy,
  IconEraser,
  IconExternalLink,
  IconInfoCircle,
  IconLock,
  IconNetwork,
  IconPlayerPause,
  IconPlayerPlay,
  IconPlayerStop,
  IconPlugOff,
  IconRefresh,
  IconRestore,
  IconTerminal2,
  IconTrash,
} from '@tabler/icons-react';
import { parseSandboxRef, safeDecodeURIComponent, sandboxLabelOrId, sandboxUuidPart } from '@/lib/sandbox-id';
import { runSandboxCommand, type ProcessRunResult } from '@/lib/data-plane-process';
import {
  openSandboxTerminal,
  type TerminalConnection,
  type TerminalSessionEvent,
} from '@/lib/data-plane-terminal';
import {
  binaryStringToBytes,
  debounce,
  isMacPlatform,
  keepCurrentConnection,
  shouldEndSessionOnDisable,
  TERMINAL_ENV,
  TERMINAL_RESIZE_DEBOUNCE_MS,
  TERMINAL_SHELL_COMMAND,
  TerminalInputGate,
  terminalEventText,
  terminalKeyAction,
  terminalLinkUrl,
  terminalNotice,
  type TerminalInput,
} from '@/lib/terminal-pane';
import { terminalColors } from '@/lib/curiosity-theme';
import { isHiddenOperationError } from '@/lib/hidden-operations';
import {
  forceConsoleSandboxAction,
  forceDeleteConsoleSandbox,
  getConsoleSandbox,
  getConsoleSnapshots,
  getPublicPage,
  getSandboxDebug,
  getSandboxOperations,
  type AdminOperationRecord,
  publicTemplateToConsoleTemplate,
  SANDBOX_READ_TIMEOUT_MS,
  updateConsoleSandbox,
  waitForAdminOperation,
} from '@/lib/public-api';
import type {
  NetworkPolicyV1,
  PublicTemplate,
  Sandbox,
  SnapshotInfo,
  Template,
} from '@/lib/types';
import { tablePagination } from '@/lib/table-pagination';
import { useAuth } from '@/lib/auth';
import { isOwnOrg } from '@/lib/own-org';
import { serialReads, withTimeout } from '@/lib/serial-reads';
import { listsSnapshotsOn } from '@/lib/admin-fallback';
import { RollbackButton, RollbackRefusalNote, useSnapshotRollback, type SnapshotRollback } from '@/components/snapshot-rollback';
import { rollbackRoute, rollbackTargets, snapshotTimeMs, type RollbackTarget } from '@/lib/rollback-targets';
import {
  formatAge,
  formatBytes,
  quarantineStatus,
  sectionData,
  sectionError,
  snapshotKey,
  snapshotStorageById,
  snapshotStorageLabel,
  type DebugSnapshot,
} from '@/lib/sandbox-debug';
import {
  CATALOG_NOTE, CATALOG_TITLE, NODE_NOTE, RECORDS_NOTE, catalogEmptyText, currentInventory, nodeEmptyText, nodeListing, observePeriodic,
  type InventoryGeneration, type NodeListing,
} from '@/lib/snapshot-catalog';
import { OperationsCard, OrgLink, PlacementCard, QuarantineCard, ResourcesCard, TimelineCard, UserLink, type DebugView } from './sandbox-insight';
import NetworkPolicyDesigner, {
  compactNetworkPolicyLabel,
  NetworkPolicyDetails,
  summarizeNetworkPolicy,
} from '@/components/network-policy-designer';
import NetworkPolicyGenerationTag from '@/components/network-policy-generation-tag';
import {
  formatNextAutoEvent,
  summarizeAutoLifecycle,
} from '@/components/auto-lifecycle';
import { PageHeader, SectionPanel, StatusPill, type SemanticTone } from '@/components/ui-primitives';

const { Text, Paragraph } = Typography;

type DetailTabKey = 'overview' | 'terminal' | 'snapshots' | 'policy';
const DETAIL_TABS: readonly DetailTabKey[] = ['overview', 'terminal', 'snapshots', 'policy'];

function readInitialTab(): DetailTabKey {
  if (typeof window === 'undefined') return 'overview';
  const raw = new URLSearchParams(window.location.search).get('tab');
  return DETAIL_TABS.includes(raw as DetailTabKey) ? (raw as DetailTabKey) : 'overview';
}

const STATE_ACTIONS: Record<string, Record<string, boolean>> = {
  creating:  { start: false, wake: false, stop: false, kill: true,  pause: false, resume: false, suspend: false, restore: false },
  created:   { start: true,  wake: true,  stop: false, kill: false, pause: false, resume: false, suspend: false, restore: false },
  started:   { start: false, wake: false, stop: true,  kill: true,  pause: true,  resume: false, suspend: true,  restore: false },
  running:   { start: false, wake: false, stop: true,  kill: true,  pause: true,  resume: false, suspend: true,  restore: false },
  stopped:   { start: true,  wake: true,  stop: false, kill: false, pause: false, resume: false, suspend: false, restore: false },
  paused:    { start: false, wake: true,  stop: false, kill: false, pause: false, resume: true,  suspend: false, restore: false },
  suspended: { start: false, wake: true,  stop: false, kill: false, pause: false, resume: false, suspend: false, restore: true },
  deleting:  { start: false, wake: false, stop: false, kill: false, pause: false, resume: false, suspend: false, restore: false },
  deleted:   { start: false, wake: false, stop: false, kill: false, pause: false, resume: false, suspend: false, restore: false },
  failed:    { start: false, wake: false, stop: false, kill: false, pause: false, resume: false, suspend: false, restore: false },
};

const TRANSIENT_ACTIONS = {
  start: false, wake: false, stop: false, kill: false,
  pause: false, resume: false, suspend: false, restore: false,
};

const TERMINAL_MIN_SPACED_VERSION_LABEL = '0.1.2';
const TERMINAL_MIN_SPACED_VERSION: SemVer = { major: 0, minor: 1, patch: 2 };

function sandboxIdWithoutDashes(sandboxId: string): string {
  return sandboxUuidPart(sandboxId).replaceAll('-', '');
}

type DatadogTimeWindowParams = {
  from_ts: string;
  to_ts: string;
  live: 'true';
};

function datadogTimeWindowParams(createdAt: string | null): DatadogTimeWindowParams {
  const now = Date.now();
  const createdAtMs = createdAt ? Date.parse(createdAt) : Number.NaN;
  const fromTs = Number.isFinite(createdAtMs) ? Math.min(createdAtMs, now) : now;

  return {
    from_ts: String(fromTs),
    to_ts: String(now),
    live: 'true',
  };
}

// The configured Datadog Logs explorer URL with the sandbox's query and time
// window; the configured URL's other parameters are kept.
function datadogLogsUrl(sandbox: Sandbox, timeWindowParams: DatadogTimeWindowParams, logsUrl: string): string {
  const sandboxUuid = sandboxUuidPart(sandbox.id);
  const sandboxPodName = `space-sbx-${sandboxIdWithoutDashes(sandbox.id)}-*`;
  const params = new URLSearchParams({
    query: `(*:${sandbox.id} OR ${sandbox.id} OR *:${sandboxUuid} OR ${sandboxUuid} OR ${sandboxPodName} OR *:${sandboxPodName})`,
    agg_m: 'count',
    agg_m_source: 'base',
    agg_t: 'count',
    cols: 'host,service',
    fromUser: 'true',
    messageDisplay: 'expanded-md',
    refresh_mode: 'paused',
    storage: 'hot',
    stream_sort: 'time,asc',
    viz: 'stream',
    ...timeWindowParams,
  });

  const url = new URL(logsUrl);
  params.forEach((value, key) => url.searchParams.set(key, value));
  return url.toString();
}

function datadogDebugDashboardUrl(
  sandbox: Sandbox,
  timeWindowParams: DatadogTimeWindowParams,
  dashboardUrl: string,
): string {
  const sandboxUuid = sandboxUuidPart(sandbox.id);
  const sandboxPodName = `space-sbx-${sandboxIdWithoutDashes(sandbox.id)}*`;
  const params = new URLSearchParams({
    fromUser: 'false',
    page: '0',
    refresh_mode: 'sliding',
    'tpl_var_new-variable[0]': '*',
    'tpl_var_sandbox_id[0]': sandboxUuid,
    'tpl_var_sandbox_pod_name[0]': sandboxPodName,
    ...timeWindowParams,
  });

  const url = new URL(dashboardUrl);
  params.forEach((value, key) => url.searchParams.set(key, value));
  return url.toString();
}

function statusTone(status: string | null): SemanticTone {
  if (!status) return 'neutral';
  if (status.endsWith('ing')) return 'info';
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
      return 'neutral';
  }
}

function statusPill(status: string | null, failureReason?: string | null) {
  const label = status || 'unknown';
  const pill = <StatusPill tone={statusTone(status)}>{label}</StatusPill>;
  if (status === 'failed' && failureReason) {
    return <Tooltip title={failureReason}><span>{pill}</span></Tooltip>;
  }
  return pill;
}

type SemVer = {
  major: number;
  minor: number;
  patch: number;
};

function parseSemVer(value: string): SemVer | null {
  const match = /^v?(\d+)\.(\d+)\.(\d+)(?:[-+].*)?$/.exec(value.trim());
  if (!match) return null;
  return {
    major: Number.parseInt(match[1], 10),
    minor: Number.parseInt(match[2], 10),
    patch: Number.parseInt(match[3], 10),
  };
}

function compareSemVer(left: SemVer, right: SemVer): number {
  if (left.major !== right.major) return left.major > right.major ? 1 : -1;
  if (left.minor !== right.minor) return left.minor > right.minor ? 1 : -1;
  if (left.patch !== right.patch) return left.patch > right.patch ? 1 : -1;
  return 0;
}

type TerminalVersionStatus =
  | { supported: true; message: null }
  | { supported: false; message: string };

function terminalVersionStatus(sandbox: Sandbox): TerminalVersionStatus {
  const version = sandbox.spaced_version?.trim() || null;
  if (!version) {
    return {
      supported: false,
      message: `Terminal is available for sandboxes running spaced ${TERMINAL_MIN_SPACED_VERSION_LABEL} or later. This sandbox has not reported a spaced version yet.`,
    };
  }
  const parsed = parseSemVer(version);
  if (!parsed) {
    return {
      supported: false,
      message: `Terminal is available for sandboxes running spaced ${TERMINAL_MIN_SPACED_VERSION_LABEL} or later. This sandbox reported an invalid spaced version: ${version}.`,
    };
  }
  if (compareSemVer(parsed, TERMINAL_MIN_SPACED_VERSION) < 0) {
    return {
      supported: false,
      message: `Terminal is available for sandboxes running spaced ${TERMINAL_MIN_SPACED_VERSION_LABEL} or later. This sandbox reports spaced ${version}.`,
    };
  }
  return { supported: true, message: null };
}

function spacedVersionDisplay(sandbox: Sandbox) {
  const version = sandbox.spaced_version?.trim();
  if (!version || !parseSemVer(version)) return <Text type="secondary">-</Text>;
  return <span className="space-mono space-tabular">{version}</span>;
}

function nodeRoleTone(role: string | null | undefined): SemanticTone {
  switch (role) {
    case 'worker': return 'info';
    case 'builder': return 'positive';
    case 'cluster': return 'warning';
    default: return 'neutral';
  }
}

function nodeDisplay(sandbox: Sandbox) {
  const node = sandbox.active_node;
  if (!node) return <Text type="secondary">unassigned</Text>;
  const label = node.name || node.address || node.id.slice(0, 8);

  return (
    <Tooltip
      title={(
        <div>
          <div><strong>ID:</strong> {node.id}</div>
          <div><strong>Role:</strong> {node.role || 'node'}</div>
          {node.address ? <div><strong>Address:</strong> {node.address}</div> : null}
          {node.managed_by ? <div><strong>Managed by:</strong> {node.managed_by}</div> : null}
        </div>
      )}
    >
      <Link href={`/dashboard/nodes/${node.id}`} style={{ textDecoration: 'none' }}>
        <StatusPill tone={nodeRoleTone(node.role)}>{label}</StatusPill>
      </Link>
    </Tooltip>
  );
}

function sandboxTemplateHash(sandbox: Sandbox) {
  return sandbox.content_hash || sandbox.image_hash;
}

function isDigestTag(tag: string) {
  return tag.startsWith('sha256:') || /^[a-f0-9]{64}$/i.test(tag);
}

function normalizedDigest(value: string) {
  return value.replace(/^sha256:/, '');
}

function visibleReleaseTags(tags: string[] | null | undefined, contentHash: string | null | undefined) {
  const contentDigest = contentHash ? normalizedDigest(contentHash) : null;
  return (tags || []).filter((tag) => {
    if (isDigestTag(tag)) return false;
    return !contentDigest || normalizedDigest(tag) !== contentDigest;
  });
}

function releaseTagsDisplay(sandbox: Sandbox) {
  const tags = visibleReleaseTags(sandbox.release_tags, sandboxTemplateHash(sandbox));
  if (tags.length === 0) return '-';

  return (
    <Space wrap size={4}>
      {tags.map((tag) => (
        <StatusPill key={tag} tone={tag === 'latest' ? 'positive' : 'info'}>
          {tag}
        </StatusPill>
      ))}
    </Space>
  );
}

function formatShortDigest(digest: string): string {
  const clean = digest.trim();
  const prefix = clean.startsWith('sha256:') ? 'sha256:' : '';
  const body = prefix ? clean.slice(prefix.length) : clean;
  if (body.length <= 20) return clean;
  return `${prefix}${body.slice(0, 12)}…${body.slice(-6)}`;
}

function templateDisplay(sandbox: Sandbox) {
  if (!sandbox.template) return '-';
  const contentHash = sandboxTemplateHash(sandbox);
  return (
    <div style={{ display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 6, minWidth: 0, maxWidth: '100%' }}>
      <span style={{ fontWeight: 'var(--fw-medium)' }}>{sandbox.template}</span>
      {contentHash ? (
        <Tooltip title={contentHash}>
          <Text
            code
            copyable={{ text: contentHash }}
            className="space-mono"
            style={{ fontSize: 12, whiteSpace: 'nowrap', maxWidth: '100%' }}
          >
            {formatShortDigest(contentHash)}
          </Text>
        </Tooltip>
      ) : null}
    </div>
  );
}

function parseCommand(input: string): string[] {
  const command = input.trim();
  return command ? ['/bin/sh', '-c', command] : [];
}

// Map the storage `type` value to the wire codec name the snapshot uses for
// its rootfs artifact. Mirrors what `scripts/space-snapshot-inspect.py sizes`
// shows in its `codec` column so the two views agree.
function snapshotCodec(type: string): { label: string; tone: SemanticTone } {
  if (type === 'full') return { label: 'full', tone: 'positive' };
  if (type === 'disk') return { label: 'btrfs-send', tone: 'info' };
  return { label: type || '-', tone: 'neutral' };
}

function snapshotStateTone(state: string): SemanticTone {
  if (state === 'ready') return 'positive';
  if (state === 'failed') return 'negative';
  return 'neutral';
}

// When no snapshot API serves the sandbox (snapshot operations not enabled for
// the operator's organization, or another organization's sandbox on a release
// without the admin snapshot list), list every snapshot record the admin
// debug route reports, which the snapshot lists filter (`RECORDS_NOTE`).
function AdminSnapshotsTable({
  snapshots,
  error,
  pending,
  nodeListing,
  nowMs,
}: {
  snapshots: DebugSnapshot[];
  error: string | null;
  pending: boolean;
  nodeListing: NodeListing;
  nowMs: number;
}) {
  const totalBytes = snapshots.reduce((acc, s) => acc + (s.size_bytes || 0), 0);
  const columns: ColumnsType<DebugSnapshot> = [
    { title: 'ID', dataIndex: 'id', ellipsis: true, render: (v: string, snap) => <Text code copyable={{ text: v }} className="space-mono">{snap.label || v}</Text> },
    {
      title: 'Codec', dataIndex: 'type', width: 110,
      render: (v: string) => {
        const codec = snapshotCodec(v);
        return <StatusPill tone={codec.tone}>{codec.label}</StatusPill>;
      },
    },
    { title: 'State', dataIndex: 'state', width: 100, render: (v: string) => <StatusPill tone={snapshotStateTone(v)}>{v}</StatusPill> },
    { title: 'Age', dataIndex: 'timestamp', width: 96, render: (v: string) => <Tooltip title={v}><span className="space-tabular">{formatAge(v, nowMs)}</span></Tooltip> },
    { title: 'Size', dataIndex: 'size_bytes', width: 100, render: (v: number | null) => <span className="space-tabular">{formatBytes(v)}</span> },
    { title: 'Tier', dataIndex: 'retention_tier', width: 90, render: (v: string | null) => v || '-' },
    { title: 'Storage', dataIndex: 'storage', width: 200, render: (v: DebugSnapshot['storage']) => snapshotStorageLabel(v) ?? '' },
    { title: 'Failure', dataIndex: 'failure_reason', render: (v: string | null) => (v ? <Text type="danger">{v}</Text> : '-') },
  ];
  return (
    <Table
      columns={columns}
      dataSource={snapshots}
      rowKey="id"
      size="small"
      className="compact-table"
      pagination={tablePagination('snapshots', 10)}
      loading={pending}
      scroll={{ x: 860 }}
      locale={{ emptyText: catalogEmptyText(!!error, nodeListing, 'records') }}
      footer={() =>
        snapshots.length === 0 ? null : (
          <div className="space-tabular" style={{ display: 'flex', justifyContent: 'space-between', fontSize: 12, color: 'var(--fg-secondary)' }}>
            <span>{snapshots.length} snapshot{snapshots.length === 1 ? '' : 's'}</span>
            <span>total {formatBytes(totalBytes)}</span>
          </div>
        )
      }
    />
  );
}

// The snapshots the sandbox's node reports keeping, from the debug view the page
// already reads on its cadence (no read of its own, and no audit event), with
// Rollback: the node rolls back only to one of these names
// (`rollbackTargets`). Each catalog row above is a `snap_` ID the node does
// not know.
function NodeSnapshotsTable({
  debugView,
  targets,
  listing,
  route,
  rollback,
  nowMs,
}: {
  debugView: DebugView;
  targets: RollbackTarget[];
  listing: NodeListing;
  route: ReturnType<typeof rollbackRoute>;
  rollback: SnapshotRollback;
  nowMs: number;
}) {
  const debug = debugView.debug;
  const error = debugView.error ?? (debug ? sectionError(debug.snapshots) : null);
  const columns: ColumnsType<RollbackTarget> = [
    { title: 'Name', key: 'name', ellipsis: true, render: (_, target) => <Text code copyable={{ text: target.snapshotName }} className="space-mono">{target.snapshotName}</Text> },
    {
      title: 'Codec', key: 'type', width: 110,
      render: (_, target) => {
        const codec = snapshotCodec(target.row.type);
        return <StatusPill tone={codec.tone}>{codec.label}</StatusPill>;
      },
    },
    { title: 'State', key: 'state', width: 100, render: (_, target) => <StatusPill tone={snapshotStateTone(target.row.state)}>{target.row.state}</StatusPill> },
    {
      title: 'Age', key: 'age', width: 96,
      render: (_, target) => {
        const at = snapshotTimeMs(target.row.timestamp);
        return <Tooltip title={target.row.timestamp}><span className="space-tabular">{at === null ? '-' : formatAge(new Date(at).toISOString(), nowMs)}</span></Tooltip>;
      },
    },
    { title: 'Size', key: 'size', width: 100, render: (_, target) => <span className="space-tabular">{formatBytes(target.row.size_bytes)}</span> },
    {
      title: 'Action', key: 'action', width: 130,
      render: (_, target) => (
        <RollbackButton snapshotName={target.snapshotName} unavailable={route.reason ?? target.unavailable} state={rollback} />
      ),
    },
  ];
  return (
    <div style={{ marginTop: 20, paddingTop: 16, borderTop: '1px solid var(--border-soft)' }}>
      <Space size={8} wrap style={{ marginBottom: 10 }}>
        <Text strong>On the node</Text>
        <Text type="secondary" style={{ fontSize: 12 }}>
          {NODE_NOTE}
        </Text>
        <RollbackRefusalNote state={rollback} />
      </Space>
      {error ? (
        <Alert type="warning" showIcon style={{ marginBottom: 10 }} title={`Could not load the node's snapshots: ${error}`} />
      ) : null}
      <Table
        columns={columns}
        dataSource={targets}
        rowKey="snapshotName"
        size="small"
        className="compact-table"
        pagination={tablePagination('node-snapshots', 10)}
        loading={!debug && !debugView.error}
        scroll={{ x: 700 }}
        locale={{ emptyText: nodeEmptyText(!!error, listing) }}
      />
    </div>
  );
}

function SnapshotsCard({
  sandboxId,
  orgId,
  sandboxStatus,
  periodicSnapshots,
  inventoryGeneration,
  ownOrg,
  debugView,
  onRollbackSettled,
  reloadKey,
  nowMs,
}: {
  sandboxId: string;
  orgId: string | null;
  sandboxStatus: string | null;
  periodicSnapshots: boolean | null;
  inventoryGeneration: number;
  ownOrg: boolean;
  debugView: DebugView;
  onRollbackSettled: () => void;
  reloadKey: number;
  nowMs: number;
}) {
  const debug = debugView.debug;
  const [snapshots, setSnapshots] = useState<SnapshotInfo[]>([]);
  const [more, setMore] = useState(false);
  const [loading, setLoading] = useState(true);
  const [snapshotsOff, setSnapshotsOff] = useState(false);
  const [adminList, setAdminList] = useState<'listed' | 'none' | 'unknown'>('unknown');
  const [listingError, setListingError] = useState<string | null>(null);
  const [staleSince, setStaleSince] = useState<number | null>(null);

  const listingRequest = useRef(0);
  const listedAt = useRef<number | null>(null);
  const refresh = (background = false) => {
    const request = ++listingRequest.current;
    if (!background) setLoading(true);
    getConsoleSnapshots(sandboxId, { ownOrg })
      .then((listing) => {
        if (request !== listingRequest.current) return;
        if (listing.via === 'none') {
          listedAt.current = null;
          setAdminList('none');
          setSnapshotsOff(true);
          setListingError(null);
          setStaleSince(null);
          return;
        }
        listedAt.current = Date.now();
        setSnapshotsOff(false);
        setListingError(null);
        setStaleSince(null);
        if (listing.via === 'admin') setAdminList('listed');
        setSnapshots(listing.rows);
        setMore(listing.via === 'admin' && listing.more);
      })
      .catch((err: any) => {
        if (request !== listingRequest.current) return;
        if (ownOrg && isHiddenOperationError(err)) {
          listedAt.current = null;
          setSnapshotsOff(true);
          setListingError(null);
          setStaleSince(null);
          return;
        }
        setListingError(err.message || 'failed to load snapshots');
        if (listedAt.current === null) {
          setSnapshotsOff(true);
        } else {
          setStaleSince(listedAt.current);
        }
      })
      .finally(() => {
        if (request === listingRequest.current) setLoading(false);
      });
  };

  useEffect(() => {
    listedAt.current = null;
    setStaleSince(null);
    setAdminList('unknown');
    refresh();
  }, [sandboxId, ownOrg]);
  const firstReload = useRef(true);
  useEffect(() => {
    if (firstReload.current) {
      firstReload.current = false;
      return;
    }
    if (listsSnapshotsOn('page-reload', ownOrg)) refresh(true);
  }, [reloadKey]);

  const route = rollbackRoute(ownOrg, adminList);
  const rollback = useSnapshotRollback({ sandboxId, orgId, via: route.via, onSettled: onRollbackSettled });
  const inventory = currentInventory(sectionData(debug?.snapshots), debugView.generation, inventoryGeneration);
  const targets = inventory ? rollbackTargets(inventory, sandboxStatus) : [];
  const listing = nodeListing(inventory ? targets.length : null, periodicSnapshots);
  const nodeSnapshots = (
    <NodeSnapshotsTable debugView={debugView} targets={targets} listing={listing} route={route} rollback={rollback} nowMs={nowMs} />
  );
  const catalogHeader = (note: string) => (
    <Space size={8} wrap style={{ marginBottom: 10 }}>
      <Text strong>{CATALOG_TITLE}</Text>
      <Text type="secondary" style={{ fontSize: 12 }}>{note}</Text>
    </Space>
  );
  const relist = () => {
    setSnapshotsOff(false);
    refresh();
  };

  const storageById = snapshotStorageById(sectionData(debug?.snapshots)?.snapshots ?? []);
  const totalBytes = snapshots.reduce((acc, s) => acc + (s.size_bytes || 0), 0);

  const columns: ColumnsType<SnapshotInfo> = [
    { title: 'Name', dataIndex: 'id', ellipsis: true, render: (v: string) => <span className="space-mono">{v}</span> },
    {
      title: 'Codec', dataIndex: 'type', width: 110,
      render: (v: string) => {
        const codec = snapshotCodec(v);
        return <StatusPill tone={codec.tone}>{codec.label}</StatusPill>;
      },
    },
    { title: 'State', dataIndex: 'state', width: 100, render: (v: string) => <StatusPill tone={snapshotStateTone(v)}>{v}</StatusPill> },
    { title: 'Timestamp', dataIndex: 'timestamp', width: 200, render: (v: string | null) => <span className="space-tabular">{v ?? '-'}</span> },
    { title: 'Size', dataIndex: 'size_bytes', width: 100, render: (v: number) => <span className="space-tabular">{formatBytes(v)}</span> },
    {
      title: 'Storage', width: 220,
      render: (_, record) => snapshotStorageLabel(storageById.get(snapshotKey(record.id))) ?? '',
    },
  ];

  const panelTitle = (
    <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
      <IconCamera size={16} stroke={1.75} style={{ color: 'var(--fg-secondary)' }} />
      <span>Snapshots</span>
    </span>
  );

  if (snapshotsOff) {
    const adminSnapshots = sectionData(debug?.snapshots)?.snapshots ?? [];
    const adminError = debugView.error ?? (debug ? sectionError(debug.snapshots) : null);
    return (
      <SectionPanel
        title={panelTitle}
        extra={
          listingError ? null : (
            <Space size={8} wrap>
              <Text type="secondary" style={{ fontSize: 12 }}>
                {!ownOrg
                  ? "This API release lists only your organization's snapshots; showing the control plane's records"
                  : "Snapshot operations are not enabled for this organization; showing the control plane's records"}
              </Text>
              {!ownOrg ? (
                <Button size="small" icon={<IconRefresh size={14} stroke={1.75} />} loading={loading} onClick={relist}>Refresh</Button>
              ) : null}
            </Space>
          )
        }
      >
        {listingError ? (
          <Alert
            type="warning"
            showIcon
            style={{ marginBottom: 10 }}
            title={`Could not load snapshots from the snapshot API: ${listingError}. Showing the snapshots the control plane records.`}
            action={<Button size="small" loading={loading} onClick={relist}>Retry</Button>}
          />
        ) : null}
        {adminError ? (
          <Alert type="warning" showIcon style={{ marginBottom: 10 }} title={`Could not load the control plane's snapshot records: ${adminError}`} />
        ) : null}
        {catalogHeader(RECORDS_NOTE)}
        <AdminSnapshotsTable snapshots={adminSnapshots} error={adminError} pending={!debug && !debugView.error} nodeListing={listing} nowMs={nowMs} />
        {nodeSnapshots}
      </SectionPanel>
    );
  }

  return (
    <SectionPanel
      title={panelTitle}
      extra={(
        <Space size={8} wrap>
          {!ownOrg && listedAt.current !== null ? (
            <Tooltip title="Another organization's snapshots are read through the admin API, and each read is recorded in the admin audit log, so this card does not re-read them on its own.">
              <Text type="secondary" className="space-tabular" style={{ fontSize: 12 }}>
                Listed {new Date(listedAt.current).toLocaleTimeString()}
              </Text>
            </Tooltip>
          ) : null}
          <Button size="small" icon={<IconRefresh size={14} stroke={1.75} />} loading={loading} onClick={relist}>Refresh</Button>
        </Space>
      )}
    >
      {listingError && staleSince !== null ? (
        <Alert
          type="warning"
          showIcon
          style={{ marginBottom: 10 }}
          title={`Could not refresh snapshots from the snapshot API: ${listingError}. Showing the listing loaded at ${new Date(staleSince).toLocaleTimeString()}; ${ownOrg ? 'the card retries every 20 s' : 'Retry to read them again'}.`}
          action={<Button size="small" onClick={relist}>Retry</Button>}
        />
      ) : null}
      {catalogHeader(CATALOG_NOTE)}
      <Table
        columns={columns}
        dataSource={snapshots}
        rowKey="id"
        loading={loading}
        size="small"
        className="compact-table"
        pagination={tablePagination('snapshots', 10)}
        scroll={{ x: 820 }}
        locale={{ emptyText: catalogEmptyText(false, listing) }}
        footer={() =>
          snapshots.length === 0 ? null : (
            <div className="space-tabular" style={{ display: 'flex', justifyContent: 'space-between', fontSize: 12, color: 'var(--fg-secondary)' }}>
              <span>
                {more
                  ? `The newest ${snapshots.length} snapshots; older ones are not listed`
                  : `${snapshots.length} snapshot${snapshots.length === 1 ? '' : 's'}`}
              </span>
              <span>total {formatBytes(totalBytes)}{more ? ' of those listed' : ''}</span>
            </div>
          )
        }
      />
      {nodeSnapshots}
    </SectionPanel>
  );
}

function ExecCard({ sandbox }: { sandbox: Sandbox }) {
  const { message } = App.useApp();
  const [command, setCommand] = useState('');
  const [running, setRunning] = useState(false);
  const [result, setResult] = useState<ProcessRunResult | null>(null);
  const [error, setError] = useState<string | null>(null);
  const enabled = sandbox.status === 'started' || sandbox.status === 'running';

  const run = async () => {
    const argv = parseCommand(command);
    if (argv.length === 0) {
      message.warning('Enter a command');
      return;
    }
    setRunning(true);
    setError(null);
    setResult(null);
    try {
      await runSandboxCommand(sandbox.id, argv, setResult);
    } catch (err: any) {
      setError(err.message || 'Process failed');
    } finally {
      setRunning(false);
    }
  };

  return (
    <SectionPanel
      title={(
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
          <IconCode size={16} stroke={1.75} style={{ color: 'var(--fg-secondary)' }} />
          <span>Run command</span>
        </span>
      )}
      subtitle="Execute a one-shot shell command over SSE"
      extra={(
        <StatusPill tone={enabled ? 'positive' : 'neutral'}>
          {enabled ? 'Sandbox started' : `Disabled (${sandbox.status || 'unknown'})`}
        </StatusPill>
      )}
    >
      <Space orientation="vertical" style={{ width: '100%' }} size={10}>
        <Input.TextArea
          value={command}
          onChange={(e) => setCommand(e.target.value)}
          placeholder='e.g. ls -la /workspace   or   bash -c "echo hi && date"'
          autoSize={{ minRows: 2, maxRows: 6 }}
          disabled={!enabled || running}
          className="space-mono"
          onPressEnter={(e) => {
            if (!e.shiftKey) {
              e.preventDefault();
              void run();
            }
          }}
        />
        <Space>
          <Button
            type="primary"
            icon={<IconPlayerPlay size={15} stroke={1.75} />}
            loading={running}
            disabled={!enabled || !command.trim()}
            onClick={run}
          >
            Run command
          </Button>
        </Space>
        {error ? <Text type="danger">{error}</Text> : null}
        {result ? (
          <div style={{ borderTop: '1px solid var(--border-soft)', paddingTop: 12 }}>
            <Descriptions size="small" column={{ xs: 1, sm: 2, md: 4 }}>
              <Descriptions.Item label="Outcome">
                {result.outcome?.type === 'status'
                  ? result.outcome.status
                  : (result.outcome?.type ?? (running ? 'running' : 'unknown'))}
              </Descriptions.Item>
              <Descriptions.Item label="Exit code">
                <span className="space-tabular">
                  {result.outcome?.type === 'exited' || result.outcome?.type === 'status'
                    ? result.outcome.exitCode
                    : '-'}
                </span>
              </Descriptions.Item>
              <Descriptions.Item label="Session">
                <span className="space-mono">{result.sessionId ?? '-'}</span>
              </Descriptions.Item>
              <Descriptions.Item label="Bytes (out / err)">
                <span className="space-tabular">{result.stdoutBytes} / {result.stderrBytes}</span>
              </Descriptions.Item>
            </Descriptions>
            {result.stdout ? (
              <div style={{ marginTop: 8 }}>
                <Text strong style={{ fontSize: 12, display: 'block', marginBottom: 4 }}>stdout</Text>
                <pre
                  className="space-mono"
                  style={{
                    background: terminalColors.background,
                    color: terminalColors.foreground,
                    border: '1px solid var(--border-base)',
                    padding: 12,
                    borderRadius: 'var(--radius-md)',
                    fontSize: 12,
                    maxHeight: 260,
                    overflow: 'auto',
                    margin: 0,
                  }}
                >
                  {result.stdout}
                </pre>
              </div>
            ) : null}
            {result.stderr ? (
              <div style={{ marginTop: 8 }}>
                <Text strong style={{ fontSize: 12, display: 'block', marginBottom: 4 }}>stderr</Text>
                <pre
                  className="space-mono"
                  style={{
                    background: terminalColors.background,
                    color: terminalColors.red || terminalColors.foreground,
                    border: '1px solid var(--border-base)',
                    padding: 12,
                    borderRadius: 'var(--radius-md)',
                    fontSize: 12,
                    maxHeight: 260,
                    overflow: 'auto',
                    margin: 0,
                  }}
                >
                  {result.stderr}
                </pre>
              </div>
            ) : null}
          </div>
        ) : null}
      </Space>
    </SectionPanel>
  );
}

type TerminalStatus = 'disconnected' | 'connecting' | 'attached' | 'closed' | 'error';

type TerminalView = {
  term: XtermTerminal;
  fit: FitAddon;
};

// Fits the terminal to its pane. A hidden tab's pane has no size, so the
// terminal keeps its last one.
function fitTerminal(view: TerminalView) {
  const proposed = view.fit.proposeDimensions();
  if (!proposed || !Number.isFinite(proposed.cols) || !Number.isFinite(proposed.rows)) return;
  if (proposed.cols < 2 || proposed.rows < 1) return;
  if (proposed.cols === view.term.cols && proposed.rows === view.term.rows) return;
  view.term.resize(proposed.cols, proposed.rows);
}

function copyText(text: string) {
  const legacy = () => {
    const onCopy = (event: ClipboardEvent) => {
      event.clipboardData?.setData('text/plain', text);
      event.preventDefault();
    };
    document.addEventListener('copy', onCopy, { capture: true, once: true });
    try {
      document.execCommand('copy');
    } finally {
      document.removeEventListener('copy', onCopy, { capture: true });
    }
  };
  if (window.isSecureContext && navigator.clipboard) {
    navigator.clipboard.writeText(text).catch(legacy);
  } else {
    legacy();
  }
}

function openTerminalLink(text: string) {
  const url = terminalLinkUrl(text);
  if (url) window.open(url, '_blank', 'noopener,noreferrer');
}

function TerminalCard({ sandbox, ownOrg, visible }: { sandbox: Sandbox; ownOrg: boolean; visible: boolean }) {
  const [status, setStatus] = useState<TerminalStatus>('disconnected');
  const [sessionId, setSessionId] = useState<string | null>(null);
  const [view, setView] = useState<TerminalView | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [loadAttempt, setLoadAttempt] = useState(0);
  const connectionRef = useRef<TerminalConnection | null>(null);
  const gateRef = useRef(new TerminalInputGate());
  const generationRef = useRef(0);
  const paneRef = useRef<HTMLDivElement | null>(null);
  const enabled = sandbox.status === 'started' || sandbox.status === 'running';
  const versionStatus = terminalVersionStatus(sandbox);
  const terminalEnabled = enabled && versionStatus.supported;
  const connecting = status === 'connecting';
  const active = connecting || status === 'attached';

  const endSession = () => {
    generationRef.current += 1;
    gateRef.current.close();
    connectionRef.current?.close();
    connectionRef.current = null;
  };

  useEffect(() => {
    if (visible && view) {
      const id = requestAnimationFrame(() => fitTerminal(view));
      return () => cancelAnimationFrame(id);
    }
  }, [visible, view]);

  useEffect(() => {
    const pane = paneRef.current;
    if (!pane) return;
    let disposed = false;
    const disposers: Array<() => void> = [];
    const disposeAll = () => {
      for (const dispose of disposers.splice(0).reverse()) dispose();
    };
    void (async () => {
      try {
        const [{ Terminal }, { FitAddon }, { WebLinksAddon }] = await Promise.all([
          import('@xterm/xterm'),
          import('@xterm/addon-fit'),
          import('@xterm/addon-web-links'),
        ]);
        if (disposed) return;
        const term = new Terminal({
          cursorBlink: true,
          fontFamily: CONSOLE_BRAND.fontMono,
          fontSize: 13,
          scrollback: 5000,
          theme: terminalColors,
          linkHandler: { activate: (_event, text) => openTerminalLink(text) },
        });
        disposers.push(() => term.dispose());
        const fit = new FitAddon();
        term.loadAddon(fit);
        term.loadAddon(new WebLinksAddon((_event, uri) => openTerminalLink(uri)));
        const mac = isMacPlatform(navigator.platform || navigator.userAgent);
        term.attachCustomKeyEventHandler((event) => {
          const action = terminalKeyAction(event, term.hasSelection(), mac);
          if (action === 'terminal') return true;
          if (event.type === 'keydown' && action !== 'paste') {
            event.preventDefault();
            if (action === 'copy') {
              copyText(term.getSelection());
              term.clearSelection();
            }
          }
          return false;
        });
        term.open(pane);
        const next = { term, fit };
        fitTerminal(next);
        term.write('\x1b[2mConnect to open an interactive shell.\x1b[22m\r\n');
        const send = (input: TerminalInput) => {
          const now = gateRef.current.write(input);
          if (now === 'discarded') term.write(terminalNotice('input typed before the shell started was discarded'));
          else if (now) connectionRef.current?.sendInput(now.data);
        };
        term.onData((data) => send({ kind: 'text', data }));
        term.onBinary((data) => send({ kind: 'bytes', data: binaryStringToBytes(data) }));
        term.onResize(({ cols, rows }) => {
          if (gateRef.current.started) connectionRef.current?.resize(cols, rows);
        });
        const refit = debounce(() => fitTerminal(next), TERMINAL_RESIZE_DEBOUNCE_MS);
        const observer = new ResizeObserver(() => refit.schedule());
        observer.observe(pane);
        disposers.push(() => refit.cancel(), () => observer.disconnect());
        setView(next);
      } catch (err: any) {
        disposeAll();
        pane.replaceChildren();
        if (!disposed) setLoadError(err?.message || String(err));
      }
    })();
    return () => {
      disposed = true;
      endSession();
      disposeAll();
    };
  }, [loadAttempt]);

  useEffect(() => {
    if (shouldEndSessionOnDisable(terminalEnabled, connectionRef.current !== null, connecting)) {
      endSession();
      setStatus('closed');
    }
  }, [terminalEnabled]);

  const handleTerminalEvent = (generation: number, event: TerminalSessionEvent) => {
    if (generation !== generationRef.current || !view) return;
    const text = terminalEventText(event);
    if (text) view.term.write(text);
    switch (event.type) {
      case 'status':
        setStatus(event.status);
        if (event.status === 'attached') view.term.focus();
        if (event.status === 'closed') endSession();
        break;
      case 'started':
        fitTerminal(view);
        connectionRef.current?.resize(view.term.cols, view.term.rows);
        for (const input of gateRef.current.start()) connectionRef.current?.sendInput(input.data);
        break;
      case 'exited':
        endSession();
        setStatus('closed');
        break;
      case 'error':
        setStatus('error');
        break;
    }
  };

  const connect = async () => {
    if (!terminalEnabled || active || !view) return;
    endSession();
    const generation = generationRef.current;
    gateRef.current.open();
    setStatus('connecting');
    setSessionId(null);
    view.term.reset();
    fitTerminal(view);
    view.term.focus();
    try {
      const connection = await openSandboxTerminal(
        sandbox.id,
        (event) => handleTerminalEvent(generation, event),
        {
          cols: view.term.cols,
          rows: view.term.rows,
          command: TERMINAL_SHELL_COMMAND,
          env: TERMINAL_ENV,
          ownOrg,
        },
      );
      const current = keepCurrentConnection(connection, generation, generationRef.current);
      if (!current) return;
      connectionRef.current = current;
      setSessionId(current.sessionId);
    } catch (err: any) {
      if (generation !== generationRef.current) return;
      endSession();
      setStatus('error');
      view.term.write(terminalNotice(`error: ${err.message || 'failed to open terminal'}`));
    }
  };

  const disconnect = () => {
    endSession();
    setStatus('closed');
    view?.term.write(terminalNotice('disconnected'));
  };

  const shortSessionId = sessionId && sessionId.length > 24
    ? `${sessionId.slice(0, 24)}...`
    : sessionId;
  const statusText = enabled
    ? (versionStatus.supported
      ? (shortSessionId ? `${status} / ${shortSessionId}` : status)
      : 'Disabled by spaced version')
    : `Disabled (${sandbox.status || 'unknown'})`;
  const pillTone: SemanticTone = status === 'attached' ? 'positive' : status === 'connecting' ? 'info' : status === 'error' ? 'negative' : 'neutral';

  return (
    <SectionPanel
      title={(
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
          <IconTerminal2 size={16} stroke={1.75} style={{ color: 'var(--fg-secondary)' }} />
          <span>Interactive terminal</span>
        </span>
      )}
      subtitle="Attach a live PTY shell over WebSocket"
      extra={(
        <Space size={8} wrap>
          <StatusPill tone={pillTone}>{statusText}</StatusPill>
          <Button
            size="small"
            icon={<IconEraser size={14} stroke={1.75} />}
            onClick={() => {
              view?.term.clear();
              view?.term.focus();
            }}
            disabled={!view}
          >
            Clear
          </Button>
          {active ? (
            <Button
              size="small"
              icon={<IconPlugOff size={14} stroke={1.75} />}
              onClick={disconnect}
              loading={connecting}
            >
              Disconnect
            </Button>
          ) : (
            <Button
              size="small"
              type="primary"
              icon={<IconPlayerPlay size={14} stroke={1.75} />}
              onClick={connect}
              disabled={!terminalEnabled || !view}
            >
              Connect
            </Button>
          )}
        </Space>
      )}
    >
      <div style={{ position: 'relative' }}>
        <Space orientation="vertical" style={{ width: '100%' }} size={10}>
          {!ownOrg ? (
            <Alert
              type="info"
              showIcon
              title={(
                <span>
                  This sandbox belongs to another organization (<OrgLink orgId={sandbox.org_id ?? null} />). The terminal opens
                  through the admin terminal route, in that organization; the session is attributed to you and recorded in the
                  admin audit log.
                </span>
              )}
            />
          ) : null}
          {loadError ? (
            <Alert
              type="error"
              showIcon
              title={`The terminal could not load: ${loadError}`}
              action={(
                <Button
                  size="small"
                  onClick={() => {
                    setLoadError(null);
                    setLoadAttempt((attempt) => attempt + 1);
                  }}
                >
                  Retry
                </Button>
              )}
            />
          ) : null}
          <div
            style={{
              background: terminalColors.background,
              border: '1px solid var(--border-base)',
              borderRadius: 'var(--radius-md)',
              padding: 10,
            }}
          >
            <div ref={paneRef} style={{ height: 440 }} />
          </div>
        </Space>
        {!versionStatus.supported ? (
          <div
            style={{
              position: 'absolute',
              inset: 0,
              display: 'flex',
              alignItems: 'center',
              justifyContent: 'center',
              padding: 24,
              background: 'var(--bg-raised)',
              borderRadius: 'var(--radius-md)',
              textAlign: 'center',
            }}
          >
            <Text type="secondary">{versionStatus.message}</Text>
          </div>
        ) : null}
      </div>
    </SectionPanel>
  );
}

function ControlButtons({ sandbox, onAction, busy }: {
  sandbox: Sandbox;
  onAction: (action: string) => void;
  busy: boolean;
}) {
  const s = sandbox.status || '';
  const transient = s.endsWith('ing');
  const actions = transient ? TRANSIENT_ACTIONS : (STATE_ACTIONS[s] || TRANSIENT_ACTIONS);
  const observedOnly = sandbox.resource_type === 'observed_local';
  const poolSlot = sandbox.resource_type === 'pool_slot';

  const btn = (
    action: string,
    enabled: boolean,
    icon: React.ReactNode,
    label: string,
    danger = false,
    primary = false,
  ) => {
    const allowed = enabled && !observedOnly && !poolSlot;
    const requiresConfirmation = action === 'kill' || action === 'stop';
    const button = (
      <Button
        size="small"
        danger={danger}
        type={primary ? 'primary' : 'default'}
        icon={icon}
        disabled={!allowed || busy}
        onClick={requiresConfirmation ? undefined : () => onAction(action)}
      >
        {label}
      </Button>
    );
    return (
      <Tooltip
        key={action}
        title={
          observedOnly
            ? 'Observed-local sandboxes are inventory only'
            : poolSlot
              ? 'Pool slots only support delete'
              : (!enabled ? `Cannot ${label.toLowerCase()} in ${s || 'unknown'} state` : label)
        }
      >
        {requiresConfirmation ? (
          <Popconfirm
            title={action === 'stop' ? `Stop sandbox ${sandboxLabelOrId(sandbox.id)}?` : 'Kill this sandbox?'}
            description={action === 'stop' ? 'Stopping interrupts current execution without guaranteeing a snapshot.' : undefined}
            okText={label}
            cancelText="Cancel"
            okButtonProps={{ danger: true }}
            onConfirm={() => {
              if (action === 'stop' && (!allowed || busy)) return;
              return onAction(action);
            }}
            disabled={!allowed || busy}
          >
            {button}
          </Popconfirm>
        ) : button}
      </Tooltip>
    );
  };

  return (
    <div
      className="space-action-toolbar" data-console-section="controls"
      style={{
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'space-between',
        gap: 10,
        flexWrap: 'wrap',
        padding: '10px 14px',
        backgroundColor: 'var(--bg-raised)',
        border: '1px solid var(--border-base)',
        borderRadius: 'var(--radius-lg)',
      }}
    >
      <Space size={6} wrap>
        {btn('start',   actions.start,   <IconPlayerPlay size={14} stroke={1.75} />, 'Start',   false, true)}
        {btn('wake',    actions.wake,    <IconBolt size={14} stroke={1.75} />, 'Wake')}
        {btn('pause',   actions.pause,   <IconPlayerPause size={14} stroke={1.75} />, 'Pause')}
        {btn('resume',  actions.resume,  <IconPlayerPlay size={14} stroke={1.75} />, 'Resume', false, actions.resume)}
        {btn('suspend', actions.suspend, <IconDeviceFloppy size={14} stroke={1.75} />, 'Suspend')}
        {btn('restore', actions.restore, <IconRestore size={14} stroke={1.75} />, 'Restore', false, actions.restore)}
      </Space>
      <Space size={6} wrap>
        {btn('stop',    actions.stop,    <IconPlayerStop size={14} stroke={1.75} />, 'Stop', true)}
        {btn('kill',    actions.kill,    <IconPlayerStop size={14} stroke={1.75} />, 'Kill', true)}
        <Popconfirm
          title={
            observedOnly
              ? 'Delete this observed local sandbox?'
              : poolSlot
                ? `Delete this ${sandbox.pool_template || 'template'} pool slot?`
                : 'Delete this sandbox?'
          }
          description={
            observedOnly
              ? 'This deletes node-local runtime state that is not tracked by a control-plane sandbox row.'
              : poolSlot
                ? 'The pool controller may recreate it to maintain the configured target size.'
                : undefined
          }
          okText="Delete"
          cancelText="Cancel"
          okButtonProps={{ danger: true }}
          onConfirm={() => onAction('delete')}
          disabled={busy}
        >
          <Button
            size="small"
            danger
            icon={<IconTrash size={14} stroke={1.75} />}
            disabled={busy}
          >
            Delete
          </Button>
        </Popconfirm>
      </Space>
    </div>
  );
}

export default function SandboxDetailPage({ dashboardUrl, logsUrl }: { dashboardUrl: string | null; logsUrl: string | null }) {
  const { message } = App.useApp();
  const params = useParams<{ id: string }>();
  const [pathname, setLocation] = useLocation();
  const { org: authOrg } = useAuth();
  const id = params.id;
  const [sandbox, setSandbox] = useState<Sandbox | null>(null);
  const [templates, setTemplates] = useState<Template[]>([]);
  const [loading, setLoading] = useState(true);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [editingNetwork, setEditingNetwork] = useState(false);
  const [activeTab, setActiveTab] = useState<DetailTabKey>(readInitialTab);
  const pollRef = useRef<ReturnType<typeof setInterval> | null>(null);
  const [errorStatus, setErrorStatus] = useState<number | null>(null);
  const [debugView, setDebugView] = useState<DebugView>({ debug: null, error: null, generation: null });
  const periodicRef = useRef<InventoryGeneration | null>(null);
  const [periodic, setPeriodic] = useState<InventoryGeneration | null>(null);
  const debug = debugView.debug;
  const [operations, setOperations] = useState<AdminOperationRecord[]>([]);
  const [operationsMore, setOperationsMore] = useState(false);
  const [operationsLoaded, setOperationsLoaded] = useState(false);
  const [operationsError, setOperationsError] = useState<string | null>(null);
  const [insightGeneration, setInsightGeneration] = useState(0);
  const insightRequest = useRef(0);
  const sandboxReads = useRef(serialReads()).current;
  const [nowMs, setNowMs] = useState(() => Date.now());
  const sandboxRef = useRef<Sandbox | null>(null);
  sandboxRef.current = sandbox;

  const handleTabChange = (nextKey: string) => {
    const key: DetailTabKey = DETAIL_TABS.includes(nextKey as DetailTabKey) ? (nextKey as DetailTabKey) : 'overview';
    setActiveTab(key);
    if (typeof window !== 'undefined') {
      const nextParams = new URLSearchParams(window.location.search);
      if (key === 'overview') nextParams.delete('tab');
      else nextParams.set('tab', key);
      const qs = nextParams.toString();
      window.history.replaceState(null, '', qs ? `${pathname}?${qs}` : pathname);
    }
  };

  const loadInsight = async (withDebug = true) => {
    const request = ++insightRequest.current;
    const current = () => request === insightRequest.current;
    const target = safeDecodeURIComponent(id);
    setNowMs(Date.now());
    setInsightGeneration((n) => n + 1);
    const generation = periodicRef.current?.generation ?? 0;
    await Promise.all([
      withDebug
        ? getSandboxDebug(target)
            .then((loaded) => { if (current()) setDebugView({ debug: loaded, error: null, generation }); })
            .catch((err: any) => { if (current()) setDebugView({ debug: null, error: err.message || 'failed to load debug data', generation }); })
        : null,
      getSandboxOperations(target, { orgId: sandboxRef.current?.org_id ?? null })
        .then(({ operations: ops, more }) => {
          if (!current()) return;
          setOperations(ops);
          setOperationsMore(more);
          setOperationsLoaded(true);
          setOperationsError(null);
        })
        .catch((err: any) => { if (current()) setOperationsError(err.message || 'failed to load operations'); }),
    ]);
  };

  const copyToClipboard = (value: string) => {
    if (typeof navigator !== 'undefined' && navigator.clipboard) {
      void navigator.clipboard.writeText(value);
      message.success('Copied');
    }
  };

  const readSandbox = async (showSpinner: boolean): Promise<boolean> => {
    try {
      const target = safeDecodeURIComponent(id);
      const loaded = await withTimeout(SANDBOX_READ_TIMEOUT_MS, (signal) => getConsoleSandbox(target, signal));
      sandboxRef.current = loaded;
      setSandbox(loaded);
      setError(null);
      setErrorStatus(null);
      const prev = periodicRef.current;
      const next = observePeriodic(prev, loaded.snapshots_enabled ?? null);
      periodicRef.current = next;
      setPeriodic(next);
      if (prev && next !== prev) void loadInsight(true);
      return true;
    } catch (err: any) {
      const status = typeof err?.status === 'number' ? err.status : null;
      setError(err.message || 'Failed to load sandbox');
      setErrorStatus(status);
      if (status === 404 && sandboxRef.current) {
        sandboxRef.current = null;
        setSandbox(null);
        void loadInsight(false);
      }
      return false;
    } finally {
      if (showSpinner) setLoading(false);
    }
  };

  const refresh = (showSpinner = false): Promise<boolean> => {
    if (showSpinner) setLoading(true);
    return sandboxReads.next(() => readSandbox(showSpinner));
  };

  useEffect(() => {
    if (!id) return;
    const ref = parseSandboxRef(safeDecodeURIComponent(id));
    if (ref && ref.publicId !== id) {
      const search = typeof window !== 'undefined' ? window.location.search : '';
      setLocation(`/dashboard/sandboxes/${ref.publicId}${search}`, { replace: true });
      return;
    }
    setLoading(true);
    void refresh(true).then((found) => loadInsight(found));
    getPublicPage<PublicTemplate>('/templates?limit=1000')
      .then((items) => setTemplates(items.map(publicTemplateToConsoleTemplate)))
      .catch(() => {});
    let ticks = 0;
    pollRef.current = setInterval(() => {
      if (typeof document !== 'undefined' && document.hidden) return;
      const wasMissing = !sandboxRef.current;
      void sandboxReads.poll(() => readSandbox(false))?.then((found) => {
        if (found && wasMissing) void loadInsight(true);
      });
      ticks += 1;
      if (ticks % 5 === 0) void loadInsight(!!sandboxRef.current);
    }, 4000);
    return () => {
      if (pollRef.current) clearInterval(pollRef.current);
    };
  }, [id]);

  const templatePolicy = useMemo(() => {
    if (!sandbox) return null;
    if (sandbox.template_network_policy) return sandbox.template_network_policy;
    if (!sandbox.template) return null;
    return templates.find((t) => t.name === sandbox.template)?.network_policy ?? null;
  }, [sandbox, templates]);

  const effectivePolicy = useMemo(() => {
    if (!sandbox) return null;
    return (
      sandbox.effective_desired_network_policy ??
      sandbox.network_policy_override ??
      sandbox.network_policy ??
      templatePolicy
    );
  }, [sandbox, templatePolicy]);

  const handleAction = async (action: string) => {
    if (!sandbox) return;
    setBusy(true);
    try {
      if (action === 'delete') {
        const operation = await forceDeleteConsoleSandbox(sandbox.id);
        message.success('Sandbox delete queued');
        await waitForAdminOperation(operation.operation_id);
        message.success('Sandbox deleted');
        setLocation('/dashboard/sandboxes');
        return;
      }
      const operation = await forceConsoleSandboxAction(sandbox.id, action);
      message.success(`${action} queued`);
      await waitForAdminOperation(operation.operation_id);
      message.success(`Sandbox ${action} completed`);
      await Promise.all([refresh(false), loadInsight()]);
    } catch (err: any) {
      message.error(err.message || `${action} failed`);
    } finally {
      setBusy(false);
    }
  };

  const handleNetworkSave = async (policy: NetworkPolicyV1) => {
    if (!sandbox) return;
    try {
      await updateConsoleSandbox(sandbox.id, {
        network_policy: { mode: 'set', policy },
      });
      setEditingNetwork(false);
      await refresh(false);
      message.success('Sandbox network policy update queued');
    } catch (err: any) {
      message.error(err.message || 'failed to update network policy');
    }
  };

  const handleNetworkClear = async () => {
    if (!sandbox) return;
    try {
      await updateConsoleSandbox(sandbox.id, {
        network_policy: { mode: 'inherit_template_default' },
      });
      setEditingNetwork(false);
      await refresh(false);
      message.success('Sandbox network policy reset queued');
    } catch (err: any) {
      message.error(err.message || 'failed to reset network policy');
    }
  };

  if (!id) return null;

  const backLink = (
    <Link
      href="/dashboard/sandboxes"
      style={{
        display: 'inline-flex',
        alignItems: 'center',
        gap: 6,
        fontSize: 13,
        color: 'var(--fg-secondary)',
        textDecoration: 'none',
        marginBottom: 10,
      }}
    >
      <IconArrowLeft size={14} stroke={1.75} />
      <span>Sandboxes</span>
    </Link>
  );

  if (loading && !sandbox) {
    return (
      <div>
        {backLink}
        <PageHeader title="Loading sandbox..." subtitle={safeDecodeURIComponent(id)} />
      </div>
    );
  }

  if (error && !sandbox) {
    const pendingCreate = errorStatus === 404
      ? operations.find((op) => op.kind === 'create_sandbox' && (op.state === 'queued' || op.state === 'running'))
      : undefined;
    if (pendingCreate) {
      return (
        <div>
          {backLink}
          <PageHeader
            title="Sandbox is being created"
            subtitle={`Create operation is ${pendingCreate.state}. This page keeps checking and loads the sandbox as soon as it appears.`}
            meta={<Text code className="space-mono">{safeDecodeURIComponent(id)}</Text>}
          />
          <OperationsCard
            operations={operations}
            more={operationsMore}
            error={operationsError}
            loaded={operationsLoaded}
            nowMs={nowMs}
          />
        </div>
      );
    }
    const gone = errorStatus === 404;
    return (
      <div>
        {backLink}
        <PageHeader
          title={gone ? 'Sandbox not found' : 'Could not load sandbox'}
          subtitle={error}
          meta={<Text code className="space-mono">{safeDecodeURIComponent(id)}</Text>}
          actions={!gone ? (
            <Button
              icon={<IconRefresh size={15} stroke={1.75} />}
              onClick={() => { void refresh(true).then((found) => loadInsight(found)); }}
            >
              Retry
            </Button>
          ) : undefined}
        />
        {operations.length || operationsError ? (
          <Space orientation="vertical" size={12} style={{ width: '100%' }}>
            {gone && operations.length ? (
              <Paragraph type="secondary" style={{ margin: 0 }}>
                The sandbox row is gone, but its lifecycle operations are still recorded:
              </Paragraph>
            ) : null}
            <OperationsCard
              operations={operations}
              more={operationsMore}
              error={operationsError}
              loaded={operationsLoaded}
              nowMs={nowMs}
            />
          </Space>
        ) : null}
      </div>
    );
  }

  if (!sandbox) return null;

  const datadogTimeWindow = datadogTimeWindowParams(sandbox.created_at);
  const datadogLogsHref = logsUrl ? datadogLogsUrl(sandbox, datadogTimeWindow, logsUrl) : null;
  const datadogDashboardHref = dashboardUrl
    ? datadogDebugDashboardUrl(sandbox, datadogTimeWindow, dashboardUrl)
    : null;
  const showSnapshots = sandbox.resource_type !== 'pool_slot';
  const ownOrg = isOwnOrg(authOrg?.id, sandbox.org_id);

  const quarantineData = debug?.quarantine !== undefined ? sectionData(debug.quarantine) : null;
  const quarantineSectionError = debug?.quarantine !== undefined ? sectionError(debug.quarantine) : null;
  const activeQuarantine = quarantineData?.active ?? null;
  const qStatus = debug?.quarantine !== undefined ? quarantineStatus(debug.quarantine, debugView.error !== null) : 'not-quarantined';
  const isQuarantined = qStatus === 'quarantined' || sandbox.status === 'quarantined';
  const hasQuarantinePanel =
    !!debug &&
    debug.quarantine !== undefined &&
    (qStatus !== 'not-quarantined' || (quarantineData?.history?.length ?? 0) > 0);

  const debugResources = sectionData(debug?.resources);
  const resourceSizeLabel = debugResources && (debugResources.vcpu || debugResources.memory_mib)
    ? [
        debugResources.vcpu ? `${debugResources.vcpu} vCPU` : null,
        debugResources.memory_mib ? `${debugResources.memory_mib} MiB` : null,
      ].filter(Boolean).join(' / ')
    : null;

  const nextAutoRaw = formatNextAutoEvent(sandbox.auto_lifecycle_status);
  const nextAutoDisplay = nextAutoRaw === '\u2014' ? '-' : nextAutoRaw;
  const lifecycleSummary = summarizeAutoLifecycle(sandbox.auto_lifecycle);

  const inspectQuarantine = () => {
    if (activeTab !== 'overview') {
      handleTabChange('overview');
    }
    setTimeout(() => {
      document.getElementById('quarantine-section')?.scrollIntoView({ behavior: 'smooth', block: 'start' });
    }, 60);
  };

  return (
    <div>
      {backLink}

      <PageHeader
        title={sandbox.name || <span className="space-mono">{sandboxLabelOrId(sandbox.id)}</span>}
        meta={(
          <Space size={8} wrap align="center">
            <span
              className="space-mono"
              style={{
                display: 'inline-flex',
                alignItems: 'center',
                gap: 6,
                fontSize: 12.5,
                color: 'var(--fg-secondary)',
                backgroundColor: 'var(--bg-subtle)',
                border: '1px solid var(--border-base)',
                borderRadius: 'var(--radius-sm)',
                padding: '2px 8px',
                maxWidth: '100%',
              }}
            >
              <span style={{ overflowWrap: 'anywhere' }}>{sandbox.id}</span>
              <Tooltip title="Copy full sandbox ID">
                <button
                  type="button"
                  onClick={() => copyToClipboard(sandbox.id)}
                  aria-label="Copy full sandbox ID"
                  style={{
                    display: 'inline-flex',
                    alignItems: 'center',
                    border: 'none',
                    background: 'transparent',
                    color: 'var(--fg-tertiary)',
                    cursor: 'pointer',
                    padding: 2,
                  }}
                >
                  <IconCopy size={13} stroke={1.75} />
                </button>
              </Tooltip>
            </span>
            {statusPill(sandbox.status, sandbox.failure_reason)}
            {isQuarantined ? (
              <StatusPill tone="negative" icon={<IconAlertTriangle size={12} stroke={1.75} />}>
                Quarantined
              </StatusPill>
            ) : null}
            {resourceSizeLabel ? (
              <StatusPill tone="neutral">
                <span className="space-tabular">{resourceSizeLabel}</span>
              </StatusPill>
            ) : null}
            {sandbox.resource_type === 'pool_slot' ? <StatusPill tone="info">Pool slot</StatusPill> : null}
            {sandbox.resource_type === 'observed_local' ? <StatusPill tone="neutral">Observed local</StatusPill> : null}
            {sandbox.volume_encryption ? (
              <Tooltip title="BYOK: this sandbox runs on encrypted volumes keyed to its org's master key">
                <span>
                  <StatusPill tone="neutral" icon={<IconLock size={12} stroke={1.75} />}>
                    BYOK encrypted
                  </StatusPill>
                </span>
              </Tooltip>
            ) : null}
          </Space>
        )}
        actions={(
          <Space size={8} wrap>
            {datadogLogsHref ? (
              <Button
                size="small"
                href={datadogLogsHref}
                target="_blank"
                rel="noreferrer"
                icon={<IconExternalLink size={14} stroke={1.75} />}
              >
                Datadog logs
              </Button>
            ) : null}
            {datadogDashboardHref ? (
              <Button
                size="small"
                href={datadogDashboardHref}
                target="_blank"
                rel="noreferrer"
                icon={<IconExternalLink size={14} stroke={1.75} />}
              >
                Debug dashboard
              </Button>
            ) : null}
            <Tooltip title="Refresh sandbox">
              <button
                type="button"
                className="space-icon-circle-btn"
                onClick={() => {
                  void refresh(true).then((found) => loadInsight(found));
                }}
                disabled={loading}
                aria-label="Refresh sandbox"
              >
                <IconRefresh size={16} stroke={1.75} />
              </button>
            </Tooltip>
          </Space>
        )}
      />

      <Space orientation="vertical" size={16} style={{ width: '100%' }}>
        <ControlButtons sandbox={sandbox} onAction={handleAction} busy={busy} />

        {isQuarantined ? (
          <div
            role="alert"
            style={{
              display: 'flex',
              alignItems: 'center',
              justifyContent: 'space-between',
              gap: 14,
              flexWrap: 'wrap',
              padding: '12px 16px',
              backgroundColor: 'var(--negative-bg-soft)',
              border: '1px solid var(--negative-border)',
              borderRadius: 'var(--radius-lg)',
            }}
          >
            <div style={{ display: 'flex', alignItems: 'flex-start', gap: 10, minWidth: 0, flex: '1 1 220px', maxWidth: '100%' }}>
              <IconAlertTriangle
                size={18}
                stroke={1.75}
                style={{ color: 'var(--negative-fg)', flexShrink: 0, marginTop: 2 }}
              />
              <div style={{ minWidth: 0 }}>
                <div style={{ fontSize: 13.5, fontWeight: 600, color: 'var(--negative-fg)' }}>
                  Sandbox is quarantined
                  {activeQuarantine?.reason_code ? `: ${activeQuarantine.reason_code}` : ''}
                </div>
                <div style={{ fontSize: 12.5, color: 'var(--fg-secondary)', marginTop: 2 }}>
                  {activeQuarantine?.reason_message
                    ? activeQuarantine.reason_message
                    : !debug && !debugView.error
                      ? 'Loading quarantine details...'
                      : quarantineSectionError || debugView.error
                        ? `Quarantine details could not be read: ${quarantineSectionError || debugView.error}`
                        : 'This sandbox is quarantined, but detailed quarantine diagnostics are currently unavailable.'}
                  {activeQuarantine?.next_action ? ` Next action: ${activeQuarantine.next_action}.` : ''}
                </div>
              </div>
            </div>
            {hasQuarantinePanel ? (
              <Button size="small" onClick={inspectQuarantine}>
                Inspect quarantine
              </Button>
            ) : null}
          </div>
        ) : null}

        <Tabs
          activeKey={activeTab}
          onChange={handleTabChange}
          items={[
            {
              key: 'overview',
              label: (
                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                  <IconInfoCircle size={15} stroke={1.75} />
                  <span>Overview & Triage</span>
                </span>
              ),
              children: (
                <Space orientation="vertical" size={16} style={{ width: '100%' }}>
                  <div
                    style={{
                      display: 'grid',
                      gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 340px), 1fr))',
                      gap: 16,
                      alignItems: 'start',
                    }}
                  >
                    <Space orientation="vertical" size={16} style={{ width: '100%' }}>
                      <SectionPanel title="Core details">
                        <Descriptions size="small" column={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>
                          <Descriptions.Item label="ID">
                            <Space size={4}>
                              <code className="space-mono">{sandboxLabelOrId(sandbox.id)}</code>
                              <Button
                                type="text"
                                size="small"
                                icon={<IconCopy size={13} stroke={1.75} />}
                                onClick={() => copyToClipboard(sandbox.id)}
                                aria-label="Copy full ID"
                              />
                            </Space>
                          </Descriptions.Item>
                          <Descriptions.Item label="Name">{sandbox.name || '-'}</Descriptions.Item>
                          <Descriptions.Item label="Template" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>{templateDisplay(sandbox)}</Descriptions.Item>
                          <Descriptions.Item label="Release tags" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>{releaseTagsDisplay(sandbox)}</Descriptions.Item>
                          <Descriptions.Item label="Runtime">{sandbox.runtime || 'fc'}</Descriptions.Item>
                          <Descriptions.Item label="spaced">{spacedVersionDisplay(sandbox)}</Descriptions.Item>
                          <Descriptions.Item label="Node" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>{nodeDisplay(sandbox)}</Descriptions.Item>
                          <Descriptions.Item label="PID">
                            <span className="space-mono space-tabular">{sandbox.pid ?? '-'}</span>
                          </Descriptions.Item>
                          <Descriptions.Item label="Disk usage">
                            <span className="space-tabular">{formatBytes(sandbox.disk_usage_bytes)}</span>
                          </Descriptions.Item>
                          <Descriptions.Item label="Image hash" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>
                            {sandbox.image_hash ? (
                              <Tooltip title={sandbox.image_hash}>
                                <Text
                                  code
                                  copyable={{ text: sandbox.image_hash }}
                                  className="space-mono"
                                  style={{ fontSize: 12, whiteSpace: 'nowrap', maxWidth: '100%' }}
                                >
                                  {formatShortDigest(sandbox.image_hash)}
                                </Text>
                              </Tooltip>
                            ) : '-'}
                          </Descriptions.Item>
                          <Descriptions.Item label="Age">
                            <span className="space-tabular">{sandbox.age || '-'}</span>
                          </Descriptions.Item>
                          <Descriptions.Item label="Uptime">
                            <span className="space-tabular">{sandbox.uptime || '-'}</span>
                          </Descriptions.Item>
                          <Descriptions.Item label="User" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>
                            <span className="space-mono" style={{ fontSize: 12, overflowWrap: 'anywhere' }}>{sandbox.user || '-'}</span>
                          </Descriptions.Item>
                          <Descriptions.Item label="Created at" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>
                            <span className="space-tabular">{sandbox.created_at || '-'}</span>
                          </Descriptions.Item>
                          <Descriptions.Item label="Org">
                            <OrgLink orgId={sandbox.org_id} />
                          </Descriptions.Item>
                          <Descriptions.Item label="Owner">
                            <UserLink userId={sandbox.user_id} />
                          </Descriptions.Item>
                          {sandbox.pool_template ? (
                            <Descriptions.Item label="Pool template" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>{sandbox.pool_template}</Descriptions.Item>
                          ) : null}
                          {sandbox.failure_reason ? (
                            <Descriptions.Item label="Failure reason" span={{ xs: 1, sm: 1, md: 2, lg: 2, xl: 2, xxl: 2 }}>
                              <Text type="danger">{sandbox.failure_reason}</Text>
                            </Descriptions.Item>
                          ) : null}
                        </Descriptions>
                      </SectionPanel>

                      <ResourcesCard view={debugView} nowMs={nowMs} />
                    </Space>

                    <Space orientation="vertical" size={16} style={{ width: '100%' }}>
                      <PlacementCard view={debugView} nowMs={nowMs} />
                      <div id="quarantine-section">
                        <QuarantineCard view={debugView} nowMs={nowMs} />
                      </div>
                    </Space>
                  </div>

                  <TimelineCard view={debugView} nowMs={nowMs} />

                  <OperationsCard
                    operations={operations}
                    more={operationsMore}
                    error={operationsError}
                    loaded={operationsLoaded}
                    nowMs={nowMs}
                  />
                </Space>
              ),
            },
            {
              key: 'terminal',
              label: (
                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                  <IconTerminal2 size={15} stroke={1.75} />
                  <span>Terminal & Exec</span>
                </span>
              ),
              children: (
                <Space orientation="vertical" size={16} style={{ width: '100%' }}>
                  <ExecCard sandbox={sandbox} />
                  <TerminalCard key={sandbox.id} sandbox={sandbox} ownOrg={ownOrg} visible={activeTab === 'terminal'} />
                </Space>
              ),
            },
            {
              key: 'snapshots',
              label: (
                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                  <IconCamera size={15} stroke={1.75} />
                  <span>Snapshots</span>
                </span>
              ),
              children: showSnapshots ? (
                <SnapshotsCard
                  sandboxId={sandbox.id}
                  orgId={sandbox.org_id ?? null}
                  sandboxStatus={sandbox.status}
                  periodicSnapshots={periodic?.periodic ?? null}
                  inventoryGeneration={periodic?.generation ?? 0}
                  ownOrg={ownOrg}
                  debugView={debugView}
                  onRollbackSettled={() => { void Promise.all([refresh(false), loadInsight()]); }}
                  reloadKey={insightGeneration}
                  nowMs={nowMs}
                />
              ) : (
                <SectionPanel title="Snapshots">
                  <Text type="secondary">
                    Snapshots are not available for warm-pool slots.
                  </Text>
                </SectionPanel>
              ),
            },
            {
              key: 'policy',
              label: (
                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                  <IconNetwork size={15} stroke={1.75} />
                  <span>Network & Lifecycle</span>
                </span>
              ),
              children: (
                <div
                  style={{
                    display: 'grid',
                    gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 340px), 1fr))',
                    gap: 16,
                    alignItems: 'start',
                  }}
                >
                  <SectionPanel
                    title={(
                      <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
                        <IconNetwork size={16} stroke={1.75} style={{ color: 'var(--fg-secondary)' }} />
                        <span>Network policy</span>
                      </span>
                    )}
                    extra={(
                      <Space size={8} wrap>
                        <NetworkPolicyGenerationTag
                          desired={sandbox.network_policy_generation}
                          applied={sandbox.network_policy_status?.observed_generation}
                          policyLabel={compactNetworkPolicyLabel(effectivePolicy)}
                          desiredSource={sandbox.network_policy_override ? 'override' : 'template'}
                          observedSource={sandbox.network_policy_status?.observed_source}
                        />
                        <Button size="small" type="primary" onClick={() => setEditingNetwork(true)}>
                          Edit network policy
                        </Button>
                      </Space>
                    )}
                  >
                    <Descriptions size="small" column={1}>
                      <Descriptions.Item label="Effective">
                        {summarizeNetworkPolicy(effectivePolicy)}
                      </Descriptions.Item>
                      <Descriptions.Item label="Source">
                        {sandbox.network_policy_override
                          ? 'override (sandbox)'
                          : (sandbox.template ? `template (${sandbox.template})` : '-')}
                      </Descriptions.Item>
                      <Descriptions.Item label="Generation">
                        <span className="space-tabular">
                          desired {sandbox.network_policy_generation ?? '-'}
                          {' / '}
                          observed {sandbox.network_policy_status?.observed_generation ?? '-'}
                        </span>
                      </Descriptions.Item>
                      <Descriptions.Item label="Desired (Postgres)">
                        <NetworkPolicyDetails policy={effectivePolicy} />
                      </Descriptions.Item>
                      <Descriptions.Item label="Observed">
                        <NetworkPolicyDetails policy={sandbox.network_policy_status?.observed_network_policy} />
                      </Descriptions.Item>
                      <Descriptions.Item label="Observed source">
                        {sandbox.network_policy_status?.observed_source ?? '-'}
                        {sandbox.network_policy_status?.observed_authority
                          ? ` / ${sandbox.network_policy_status.observed_authority}`
                          : ''}
                      </Descriptions.Item>
                      <Descriptions.Item label="Observed at">
                        <span className="space-tabular">{sandbox.network_policy_status?.observed_at ?? '-'}</span>
                      </Descriptions.Item>
                      {sandbox.network_policy_status?.conditions?.length ? (
                        <Descriptions.Item label="Conditions">
                          <Space wrap size={4}>
                            {sandbox.network_policy_status.conditions.map((c, idx) => (
                              <Tooltip
                                key={`${c.type}-${idx}`}
                                title={c.message || c.reason || c.type}
                              >
                                <span>
                                  <StatusPill tone={c.status === 'True' ? 'positive' : c.status === 'False' ? 'negative' : 'neutral'}>
                                    {c.type}: {c.status}
                                  </StatusPill>
                                </span>
                              </Tooltip>
                            ))}
                          </Space>
                        </Descriptions.Item>
                      ) : null}
                    </Descriptions>
                  </SectionPanel>

                  <SectionPanel
                    title={(
                      <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
                        <IconClock size={16} stroke={1.75} style={{ color: 'var(--fg-secondary)' }} />
                        <span>Auto-lifecycle policy</span>
                      </span>
                    )}
                  >
                    <Descriptions size="small" column={1}>
                      <Descriptions.Item label="Summary">
                        <StatusPill tone={lifecycleSummary === 'off' ? 'neutral' : 'info'}>
                          {lifecycleSummary}
                        </StatusPill>
                      </Descriptions.Item>
                      <Descriptions.Item label="Next scheduled event">
                        <span className="space-tabular">{nextAutoDisplay}</span>
                      </Descriptions.Item>
                      <Descriptions.Item label="Wake sources">
                        {sandbox.auto_lifecycle?.wake?.on?.length
                          ? sandbox.auto_lifecycle.wake.on.join(', ')
                          : 'none'}
                      </Descriptions.Item>
                      <Descriptions.Item label="Configured stages">
                        {sandbox.auto_lifecycle?.stages?.length ? (
                          <Space orientation="vertical" size={4}>
                            {sandbox.auto_lifecycle.stages.map((stage, idx) => (
                              <span key={`${stage.condition_set}-${idx}`} className="space-tabular">
                                <strong>{stage.condition_set}</strong>: {stage.action} after {stage.at}
                              </span>
                            ))}
                          </Space>
                        ) : (
                          <Text type="secondary">No idle stages configured</Text>
                        )}
                      </Descriptions.Item>
                    </Descriptions>
                  </SectionPanel>
                </div>
              ),
            },
          ]}
        />
      </Space>

      {editingNetwork ? (
        <NetworkPolicyDesigner
          open={editingNetwork}
          targetKind="sandbox"
          targetName={sandboxLabelOrId(sandbox.id)}
          templateName={sandbox.template}
          policy={sandbox.network_policy_override}
          templatePolicy={templatePolicy}
          onClose={() => setEditingNetwork(false)}
          onSave={handleNetworkSave}
          onClear={handleNetworkClear}
        />
      ) : null}
    </div>
  );
}

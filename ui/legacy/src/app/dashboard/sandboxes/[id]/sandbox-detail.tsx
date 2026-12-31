import { useEffect, useMemo, useRef, useState } from 'react';
import { Link, useLocation, useParams } from 'wouter';
import {
  Alert,
  Button,
  Card,
  Descriptions,
  Input,
  App,
  Popconfirm,
  Space,
  Table,
  Tag,
  Tooltip,
  Typography,
  theme,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import type { Terminal as XtermTerminal } from '@xterm/xterm';
import type { FitAddon } from '@xterm/addon-fit';
import '@xterm/xterm/css/xterm.css';
import {
  ArrowLeftOutlined,
  CameraOutlined,
  ClearOutlined,
  CodeOutlined,
  CopyOutlined,
  DeleteOutlined,
  DesktopOutlined,
  DisconnectOutlined,
  LockOutlined,
  PauseCircleOutlined,
  PlayCircleOutlined,
  ReloadOutlined,
  RightOutlined,
  RollbackOutlined,
  SaveOutlined,
  StopOutlined,
  ThunderboltOutlined,
} from '@ant-design/icons';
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
import { formatAge, formatBytes, sectionData, sectionError, snapshotKey, snapshotStorageById, snapshotStorageLabel, type DebugSnapshot } from '@/lib/sandbox-debug';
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

const { Title, Text, Paragraph } = Typography;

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

function statusTag(status: string | null, failureReason?: string | null) {
  if (!status) return <Tag>unknown</Tag>;
  const colorMap: Record<string, string> = {
    started: 'green', running: 'green', created: 'gold', stopped: 'default',
    paused: 'orange', suspended: 'purple', failed: 'red',
  };
  const tag = (
    <Tag color={status.endsWith('ing') ? 'processing' : (colorMap[status] || 'default')}>
      {status}
    </Tag>
  );
  if (status === 'failed' && failureReason) {
    return <Tooltip title={failureReason}>{tag}</Tooltip>;
  }
  return tag;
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
  return version;
}

function nodeRoleColor(role: string | null | undefined) {
  switch (role) {
    case 'worker': return 'blue';
    case 'builder': return 'green';
    case 'cluster': return 'gold';
    default: return 'default';
  }
}

function nodeDisplay(sandbox: Sandbox) {
  const active = sandbox.active_node;
  const node = active;
  if (!node) return <Text type="secondary">unassigned</Text>;
  const label = node.name || node.address || node.id.slice(0, 8);

  const tag = (
    <Tag color={nodeRoleColor(node.role)}>
      {label}
    </Tag>
  );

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
      {tag}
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
  if (tags.length === 0) return '—';

  return (
    <Space wrap size={4}>
      {tags.map((tag) => (
        <Tag key={tag} color={tag === 'latest' ? 'green' : 'blue'} style={{ marginRight: 0 }}>
          {tag}
        </Tag>
      ))}
    </Space>
  );
}

function templateDisplay(sandbox: Sandbox) {
  if (!sandbox.template) return '—';
  const contentHash = sandboxTemplateHash(sandbox);
  return (
    <Space orientation="vertical" size={0} style={{ maxWidth: '100%' }}>
      <span>{sandbox.template}</span>
      {contentHash ? (
        <Text
          code
          copyable={{ text: contentHash }}
          style={{ fontSize: 12, whiteSpace: 'normal', wordBreak: 'break-all' }}
        >
          {contentHash}
        </Text>
      ) : null}
    </Space>
  );
}

function parseCommand(input: string): string[] {
  const command = input.trim();
  return command ? ['/bin/sh', '-c', command] : [];
}

function CollapsibleCard({
  title,
  extra,
  children,
  defaultOpen = true,
  keepMounted = false,
}: {
  title: React.ReactNode;
  extra?: React.ReactNode;
  children: React.ReactNode;
  defaultOpen?: boolean;
  // Hide the collapsed body instead of unmounting it.
  keepMounted?: boolean;
}) {
  const [open, setOpen] = useState(defaultOpen);
  return (
    <Card
      size="small"
      title={(
        <Button
          type="text"
          size="small"
          icon={<RightOutlined rotate={open ? 90 : 0} />}
          onClick={() => setOpen((current) => !current)}
          style={{ padding: 0, height: 'auto', fontWeight: 600 }}
        >
          {title}
        </Button>
      )}
      extra={extra}
    >
      {keepMounted ? <div hidden={!open}>{children}</div> : (open ? children : null)}
    </Card>
  );
}

// Map the storage `type` value to the wire codec name the snapshot uses for
// its rootfs artifact. Mirrors what `scripts/space-snapshot-inspect.py sizes`
// shows in its `codec` column so the two views agree.
function snapshotCodec(type: string): { label: string; color: string } {
  if (type === 'full') return { label: 'full', color: 'green' };
  if (type === 'disk') return { label: 'btrfs-send', color: 'blue' };
  return { label: type || '—', color: 'default' };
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
  const { token } = theme.useToken();
  const totalBytes = snapshots.reduce((acc, s) => acc + (s.size_bytes || 0), 0);
  const columns: ColumnsType<DebugSnapshot> = [
    { title: 'ID', dataIndex: 'id', ellipsis: true, render: (v: string, snap) => <Text code copyable={{ text: v }}>{snap.label || v}</Text> },
    {
      title: 'Codec', dataIndex: 'type', width: 110,
      render: (v: string) => {
        const codec = snapshotCodec(v);
        return <Tag color={codec.color}>{codec.label}</Tag>;
      },
    },
    { title: 'State', dataIndex: 'state', width: 100, render: (v: string) => <Tag color={v === 'ready' ? 'green' : v === 'failed' ? 'red' : 'default'}>{v}</Tag> },
    { title: 'Age', dataIndex: 'timestamp', width: 90, render: (v: string) => <Tooltip title={v}>{formatAge(v, nowMs)}</Tooltip> },
    { title: 'Size', dataIndex: 'size_bytes', width: 100, render: (v: number | null) => formatBytes(v) },
    { title: 'Tier', dataIndex: 'retention_tier', width: 90, render: (v: string | null) => v || '—' },
    { title: 'Storage', dataIndex: 'storage', width: 200, render: (v: DebugSnapshot['storage']) => snapshotStorageLabel(v) ?? '' },
    { title: 'Failure', dataIndex: 'failure_reason', render: (v: string | null) => (v ? <Text type="danger">{v}</Text> : '—') },
  ];
  return (
    <Table
      columns={columns}
      dataSource={snapshots}
      rowKey="id"
      size="small"
      pagination={tablePagination('snapshots', 10)}
      loading={pending}
      locale={{ emptyText: catalogEmptyText(!!error, nodeListing, 'records') }}
      footer={() =>
        snapshots.length === 0 ? null : (
          <div style={{ display: 'flex', justifyContent: 'space-between', fontSize: 12, color: token.colorTextSecondary }}>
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
    { title: 'Name', key: 'name', ellipsis: true, render: (_, target) => <Text code copyable={{ text: target.snapshotName }}>{target.snapshotName}</Text> },
    {
      title: 'Codec', key: 'type', width: 110,
      render: (_, target) => {
        const codec = snapshotCodec(target.row.type);
        return <Tag color={codec.color}>{codec.label}</Tag>;
      },
    },
    { title: 'State', key: 'state', width: 100, render: (_, target) => <Tag color={target.row.state === 'ready' ? 'green' : 'default'}>{target.row.state}</Tag> },
    {
      title: 'Age', key: 'age', width: 90,
      render: (_, target) => {
        const at = snapshotTimeMs(target.row.timestamp);
        return <Tooltip title={target.row.timestamp}>{at === null ? '—' : formatAge(new Date(at).toISOString(), nowMs)}</Tooltip>;
      },
    },
    // The node inventory stores an unmeasured size as 0; named btrfs snapshots are never sized.
    { title: 'Size', key: 'size', width: 100, render: (_, target) => formatBytes(target.row.size_bytes || null) },
    {
      title: 'Action', key: 'action', width: 130,
      render: (_, target) => (
        <RollbackButton snapshotName={target.snapshotName} unavailable={route.reason ?? target.unavailable} state={rollback} />
      ),
    },
  ];
  return (
    <div style={{ marginTop: 16 }}>
      <Space size={8} wrap style={{ marginBottom: 8 }}>
        <Text strong>On the node</Text>
        <Text type="secondary" style={{ fontSize: 12 }}>
          {NODE_NOTE}
        </Text>
        <RollbackRefusalNote state={rollback} />
      </Space>
      {error ? (
        <Alert type="warning" showIcon style={{ marginBottom: 8 }} title={`Could not load the node's snapshots: ${error}`} />
      ) : null}
      <Table
        columns={columns}
        dataSource={targets}
        rowKey="snapshotName"
        size="small"
        pagination={tablePagination('node-snapshots', 10)}
        loading={!debug && !debugView.error}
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
  // Whether the node runs the sandbox with periodic snapshots on (its
  // observed `snapshots_enabled`), or null when the API does not say.
  periodicSnapshots: boolean | null;
  // The inventory generation `periodicSnapshots` was observed in: a debug
  // view read in an older one shows no node rows (`currentInventory`).
  inventoryGeneration: number;
  // `isOwnOrg`: the operator's own organization lists through the public
  // routes; another lists through the admin list (see `listSnapshots`).
  ownOrg: boolean;
  debugView: DebugView;
  // Runs once a rollback's outcome is known: the page reloads, as after any
  // action.
  onRollbackSettled: () => void;
  // Changes on every insight load (the page's Refresh, each action, and every
  // 20 s). The own organization's card lists its snapshots again each time;
  // another organization's does not, because each admin list read writes an
  // admin audit event: it lists when it opens and on its Refresh button. A
  // failed listing after a good one keeps the last good one, with a warning;
  // a card whose first listing failed recovers at the next listing that
  // succeeds.
  reloadKey: number;
  nowMs: number;
}) {
  const debug = debugView.debug;
  const { token } = theme.useToken();
  const [snapshots, setSnapshots] = useState<SnapshotInfo[]>([]);
  // The admin page held `ADMIN_SNAPSHOT_PAGE_LIMIT` rows and older ones exist.
  const [more, setMore] = useState(false);
  const [loading, setLoading] = useState(true);
  const [snapshotsOff, setSnapshotsOff] = useState(false);
  // What the admin list last answered for this sandbox, which decides
  // whether another organization's rollback is offered (`rollbackRoute`).
  const [adminList, setAdminList] = useState<'listed' | 'none' | 'unknown'>('unknown');
  const [listingError, setListingError] = useState<string | null>(null);
  // When the shown listing loaded, while a later listing has failed.
  const [staleSince, setStaleSince] = useState<number | null>(null);

  // Retries and Refresh can overlap; only the newest listing may write.
  const listingRequest = useRef(0);
  // When the last good listing of this sandbox loaded, if one has.
  const listedAt = useRef<number | null>(null);
  const refresh = (background = false) => {
    const request = ++listingRequest.current;
    if (!background) setLoading(true);
    getConsoleSnapshots(sandboxId, { ownOrg })
      .then((listing) => {
        if (request !== listingRequest.current) return;
        // Another organization's sandbox on a release without the admin
        // list: the admin view below lists its snapshots.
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
        // A hidden operation means snapshots are not enabled: the admin view
        // below lists them.
        if (ownOrg && isHiddenOperationError(err)) {
          listedAt.current = null;
          setSnapshotsOff(true);
          setListingError(null);
          setStaleSince(null);
          return;
        }
        setListingError(err.message || 'failed to load snapshots');
        // Any other failure after a good listing keeps that listing; without
        // one, the admin view lists the snapshots.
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

  // Rollback goes to the node's snapshots (`NodeSnapshotsTable`); the catalog
  // listing is display-only.
  const route = rollbackRoute(ownOrg, adminList);
  const rollback = useSnapshotRollback({ sandboxId, orgId, via: route.via, onSettled: onRollbackSettled });
  // The node's list, which the empty catalog points at. An inventory the
  // debug view does not carry is unknown, not empty, and so is one read in an
  // older generation than the periodic state shown; the page reads it again
  // as soon as that state changes. An unknown inventory shows no rows, so it
  // offers no Rollback either.
  const inventory = currentInventory(sectionData(debug?.snapshots), debugView.generation, inventoryGeneration);
  const targets = inventory ? rollbackTargets(inventory, sandboxStatus) : [];
  const listing = nodeListing(inventory ? targets.length : null, periodicSnapshots);
  const nodeSnapshots = (
    <NodeSnapshotsTable debugView={debugView} targets={targets} listing={listing} route={route} rollback={rollback} nowMs={nowMs} />
  );
  const catalogHeader = (note: string) => (
    <Space size={8} wrap style={{ marginBottom: 8 }}>
      <Text strong>{CATALOG_TITLE}</Text>
      <Text type="secondary" style={{ fontSize: 12 }}>{note}</Text>
    </Space>
  );
  // Refresh and Retry. In a view that showed the control plane's records
  // instead (no listing yet, or a release without the admin list), the
  // snapshot API is asked again from the start: an API rolled out since
  // can answer it.
  const relist = () => {
    setSnapshotsOff(false);
    refresh();
  };

  const storageById = snapshotStorageById(sectionData(debug?.snapshots)?.snapshots ?? []);

  // Unknown when any listed size is unknown, rather than a partial sum.
  const totalBytes = snapshots.some((s) => s.size_bytes == null)
    ? null
    : snapshots.reduce((acc, s) => acc + (s.size_bytes ?? 0), 0);

  const columns: ColumnsType<SnapshotInfo> = [
    { title: 'Name', dataIndex: 'id', ellipsis: true },
    {
      title: 'Codec', dataIndex: 'type', width: 110,
      render: (v: string) => {
        const codec = snapshotCodec(v);
        return <Tag color={codec.color}>{codec.label}</Tag>;
      },
    },
    { title: 'State', dataIndex: 'state', width: 100, render: (v: string) => <Tag color={v === 'ready' ? 'green' : v === 'failed' ? 'red' : 'default'}>{v}</Tag> },
    { title: 'Timestamp', dataIndex: 'timestamp', width: 200, render: (v: string | null) => v ?? '—' },
    { title: 'Size', dataIndex: 'size_bytes', width: 100, render: (v: number | null) => formatBytes(v) },
    {
      title: 'Storage', width: 220,
      render: (_, record) => snapshotStorageLabel(storageById.get(snapshotKey(record.id))) ?? '',
    },
  ];
  if (snapshotsOff) {
    const adminSnapshots = sectionData(debug?.snapshots)?.snapshots ?? [];
    const adminError = debugView.error ?? (debug ? sectionError(debug.snapshots) : null);
    return (
      <Card
        size="small"
        title={<Space><CameraOutlined /> Snapshots</Space>}
        extra={
          listingError ? null : (
            <Space size={8} wrap>
              <Text type="secondary" style={{ fontSize: 12 }}>
                {!ownOrg
                  ? "This API release lists only your organization's snapshots; showing the control plane's records"
                  : "Snapshot operations are not enabled for this organization; showing the control plane's records"}
              </Text>
              {!ownOrg ? (
                <Button size="small" icon={<ReloadOutlined />} loading={loading} onClick={relist}>Refresh</Button>
              ) : null}
            </Space>
          )
        }
      >
        {listingError ? (
          <Alert
            type="warning"
            showIcon
            style={{ marginBottom: 8 }}
            title={`Could not load snapshots from the snapshot API: ${listingError}. Showing the snapshots the control plane records.`}
            action={<Button size="small" loading={loading} onClick={relist}>Retry</Button>}
          />
        ) : null}
        {adminError ? (
          <Alert type="warning" showIcon style={{ marginBottom: 8 }} title={`Could not load the control plane's snapshot records: ${adminError}`} />
        ) : null}
        {catalogHeader(RECORDS_NOTE)}
        <AdminSnapshotsTable snapshots={adminSnapshots} error={adminError} pending={!debug && !debugView.error} nodeListing={listing} nowMs={nowMs} />
        {nodeSnapshots}
      </Card>
    );
  }

  return (
    <Card
      size="small"
      title={<Space><CameraOutlined /> Snapshots</Space>}
      extra={(
        <Space size={8} wrap>
          {!ownOrg && listedAt.current !== null ? (
            <Tooltip title="Another organization's snapshots are read through the admin API, and each read is recorded in the admin audit log, so this card does not re-read them on its own.">
              <Text type="secondary" style={{ fontSize: 12 }}>Listed {new Date(listedAt.current).toLocaleTimeString()}</Text>
            </Tooltip>
          ) : null}
          <Button size="small" icon={<ReloadOutlined />} onClick={relist}>Refresh</Button>
        </Space>
      )}
    >
      {listingError && staleSince !== null ? (
        <Alert
          type="warning"
          showIcon
          style={{ marginBottom: 8 }}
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
        pagination={tablePagination('snapshots', 10)}
        locale={{ emptyText: catalogEmptyText(false, listing) }}
        footer={() =>
          snapshots.length === 0 ? null : (
            <div style={{ display: 'flex', justifyContent: 'space-between', fontSize: 12, color: token.colorTextSecondary }}>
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
    </Card>
  );
}

function ExecCard({ sandbox }: { sandbox: Sandbox }) {
  const { message } = App.useApp();
  const { token } = theme.useToken();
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
    <CollapsibleCard
      title={<Space><CodeOutlined /> Command</Space>}
      extra={(
        <Text type="secondary" style={{ fontSize: 12 }}>
          {enabled ? 'Sandbox started' : `Disabled (status: ${sandbox.status || 'unknown'})`}
        </Text>
      )}
    >
      <Space orientation="vertical" style={{ width: '100%' }} size={8}>
        <Input.TextArea
          value={command}
          onChange={(e) => setCommand(e.target.value)}
          placeholder='e.g. ls -la /workspace   or   bash -c "echo hi && date"'
          autoSize={{ minRows: 2, maxRows: 6 }}
          disabled={!enabled || running}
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
            icon={<PlayCircleOutlined />}
            loading={running}
            disabled={!enabled || !command.trim()}
            onClick={run}
          >
            Run
          </Button>
        </Space>
        {error ? <Text type="danger">{error}</Text> : null}
        {result ? (
          <div style={{ borderTop: `1px solid ${token.colorBorderSecondary}`, paddingTop: 8 }}>
            <Descriptions size="small" column={3}>
              <Descriptions.Item label="Outcome">
                {result.outcome?.type === 'status'
                  ? result.outcome.status
                  : (result.outcome?.type ?? (running ? 'running' : 'unknown'))}
              </Descriptions.Item>
              <Descriptions.Item label="Exit code">
                {result.outcome?.type === 'exited' || result.outcome?.type === 'status'
                  ? result.outcome.exitCode
                  : '—'}
              </Descriptions.Item>
              <Descriptions.Item label="Session">
                {result.sessionId ?? '—'}
              </Descriptions.Item>
              <Descriptions.Item label="Bytes">
                {result.stdoutBytes} / {result.stderrBytes}
              </Descriptions.Item>
            </Descriptions>
            {result.stdout ? (
              <>
                <Text strong style={{ fontSize: 12 }}>stdout</Text>
                <pre style={{
                  background: token.colorFillQuaternary, padding: 8, borderRadius: token.borderRadiusSM,
                  fontSize: 12, maxHeight: 240, overflow: 'auto',
                }}>{result.stdout}</pre>
              </>
            ) : null}
            {result.stderr ? (
              <>
                <Text strong style={{ fontSize: 12 }}>stderr</Text>
                <pre style={{
                  background: token.colorFillQuaternary, padding: 8, borderRadius: token.borderRadiusSM,
                  fontSize: 12, maxHeight: 240, overflow: 'auto',
                }}>{result.stderr}</pre>
              </>
            ) : null}
          </div>
        ) : null}
      </Space>
    </CollapsibleCard>
  );
}

type TerminalStatus = 'disconnected' | 'connecting' | 'attached' | 'closed' | 'error';

type TerminalView = {
  term: XtermTerminal;
  fit: FitAddon;
};

// Fits the terminal to its pane. A collapsed card's pane has no size, so the
// terminal keeps its last one.
function fitTerminal(view: TerminalView) {
  const proposed = view.fit.proposeDimensions();
  if (!proposed || !Number.isFinite(proposed.cols) || !Number.isFinite(proposed.rows)) return;
  if (proposed.cols < 2 || proposed.rows < 1) return;
  if (proposed.cols === view.term.cols && proposed.rows === view.term.rows) return;
  view.term.resize(proposed.cols, proposed.rows);
}

// Without the async clipboard (an insecure origin, or a refusal), a copy
// command carries the text instead.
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

// Sandbox output is untrusted: only an http(s) link opens, in a new tab that
// gets neither this page as its opener nor its URL as the referrer.
function openTerminalLink(text: string) {
  const url = terminalLinkUrl(text);
  if (url) window.open(url, '_blank', 'noopener,noreferrer');
}

function TerminalCard({ sandbox, ownOrg }: { sandbox: Sandbox; ownOrg: boolean }) {
  const { token } = theme.useToken();
  const [status, setStatus] = useState<TerminalStatus>('disconnected');
  const [sessionId, setSessionId] = useState<string | null>(null);
  const [view, setView] = useState<TerminalView | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [loadAttempt, setLoadAttempt] = useState(0);
  const connectionRef = useRef<TerminalConnection | null>(null);
  // The data plane takes input and resizes once the shell has started; what
  // is typed before then is held and sent in order.
  const gateRef = useRef(new TerminalInputGate());
  // Each Connect starts a generation; a superseded session's late events and
  // connection are dropped.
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
    const pane = paneRef.current;
    if (!pane) return;
    let disposed = false;
    const disposers: Array<() => void> = [];
    const disposeAll = () => {
      for (const dispose of disposers.splice(0).reverse()) dispose();
    };
    void (async () => {
      try {
        // xterm touches the DOM as it loads, so it is imported in the browser only.
        const [{ Terminal }, { FitAddon }, { WebLinksAddon }] = await Promise.all([
          import('@xterm/xterm'),
          import('@xterm/addon-fit'),
          import('@xterm/addon-web-links'),
        ]);
        if (disposed) return;
        const term = new Terminal({
          cursorBlink: true,
          fontFamily: 'ui-monospace, SFMono-Regular, Menlo, Consolas, monospace',
          fontSize: 13,
          scrollback: 5000,
          theme: terminalColors,
          // OSC 8 hyperlinks open as the addon's plain-text links do.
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
            // A copy chord with nothing selected still must not reach the
            // browser, where Ctrl+Shift+C opens the DevTools picker.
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
        // The pane may have changed size while the session opened.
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
    // A session left open by a retryable error is replaced, not leaked.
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
    ? `${sessionId.slice(0, 24)}…`
    : sessionId;
  const statusText = enabled
    ? (versionStatus.supported
      ? (shortSessionId ? `${status} · ${shortSessionId}` : status)
      : 'Disabled by spaced version')
    : `Disabled (status: ${sandbox.status || 'unknown'})`;

  return (
    <CollapsibleCard
      // The emulator and its session survive a collapse.
      keepMounted
      title={<Space><DesktopOutlined /> Terminal</Space>}
      extra={(
        <Space>
          <Text type="secondary" style={{ fontSize: 12 }}>{statusText}</Text>
          <Button
            size="small"
            icon={<ClearOutlined />}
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
              icon={<DisconnectOutlined />}
              onClick={disconnect}
              loading={connecting}
            >
              Disconnect
            </Button>
          ) : (
            <Button
              size="small"
              type="primary"
              icon={<PlayCircleOutlined />}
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
        <Space orientation="vertical" style={{ width: '100%' }} size={8}>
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
              border: `1px solid ${token.colorBorder}`,
              borderRadius: token.borderRadiusSM,
              padding: 8,
            }}
          >
            <div ref={paneRef} style={{ height: 420 }} />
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
              background: token.colorBgContainer,
              borderRadius: 4,
              textAlign: 'center',
            }}
          >
            <Text type="secondary">{versionStatus.message}</Text>
          </div>
        ) : null}
      </div>
    </CollapsibleCard>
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
    <Space wrap>
      {btn('start',   actions.start,   <PlayCircleOutlined />, 'Start',   false, true)}
      {btn('wake',    actions.wake,    <ThunderboltOutlined />, 'Wake')}
      {btn('pause',   actions.pause,   <PauseCircleOutlined />, 'Pause')}
      {btn('resume',  actions.resume,  <PlayCircleOutlined />, 'Resume')}
      {btn('suspend', actions.suspend, <SaveOutlined />, 'Suspend')}
      {btn('restore', actions.restore, <RollbackOutlined />, 'Restore')}
      {btn('stop',    actions.stop,    <StopOutlined />, 'Stop', true)}
      {btn('kill',    actions.kill,    <StopOutlined />, 'Kill', true)}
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
        onConfirm={() => onAction('delete')}
        disabled={busy}
      >
        <Button
          size="small"
          danger
          icon={<DeleteOutlined />}
          disabled={busy}
        >
          Delete
        </Button>
      </Popconfirm>
    </Space>
  );
}

export default function SandboxDetailPage({ dashboardUrl, logsUrl }: { dashboardUrl: string | null; logsUrl: string | null }) {
  const { message } = App.useApp();
  const params = useParams<{ id: string }>();
  const [, setLocation] = useLocation();
  const { org: authOrg } = useAuth();
  const id = params.id;
  const [sandbox, setSandbox] = useState<Sandbox | null>(null);
  const [templates, setTemplates] = useState<Template[]>([]);
  const [loading, setLoading] = useState(true);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [editingNetwork, setEditingNetwork] = useState(false);
  const pollRef = useRef<ReturnType<typeof setInterval> | null>(null);
  const [errorStatus, setErrorStatus] = useState<number | null>(null);
  const [debugView, setDebugView] = useState<DebugView>({ debug: null, error: null, generation: null });
  // The periodic state last observed and the node inventory's generation,
  // which each change of that state bumps. The ref is what a debug read starts
  // in; the state is what renders.
  const periodicRef = useRef<InventoryGeneration | null>(null);
  const [periodic, setPeriodic] = useState<InventoryGeneration | null>(null);
  const debug = debugView.debug;
  const [operations, setOperations] = useState<AdminOperationRecord[]>([]);
  const [operationsMore, setOperationsMore] = useState(false);
  const [operationsLoaded, setOperationsLoaded] = useState(false);
  const [operationsError, setOperationsError] = useState<string | null>(null);
  // Bumped on every insight load, so the snapshot card lists again with it.
  const [insightGeneration, setInsightGeneration] = useState(0);
  // Only the newest insight request may write its answers.
  const insightRequest = useRef(0);
  // Sandbox reads run one at a time, so an older answer never lands after a
  // newer one.
  const sandboxReads = useRef(serialReads()).current;
  const [nowMs, setNowMs] = useState(() => Date.now());
  const sandboxRef = useRef<Sandbox | null>(null);
  sandboxRef.current = sandbox;

  // The debug and operations reads are heavier than the sandbox row, so they
  // refresh on load, on Refresh, after an action, and every 20 s.
  // `withDebug` is false when the sandbox row is gone: the debug route has
  // nothing for it, while its operations are still recorded.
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

  // Reads the sandbox row and writes what it found; true when it found it.
  const readSandbox = async (showSpinner: boolean): Promise<boolean> => {
    try {
      // A read with no answer fails, so it cannot hold the serialized reads.
      const target = safeDecodeURIComponent(id);
      const loaded = await withTimeout(SANDBOX_READ_TIMEOUT_MS, (signal) => getConsoleSandbox(target, signal));
      // The insight reads that follow use the org before the next render.
      sandboxRef.current = loaded;
      setSandbox(loaded);
      setError(null);
      setErrorStatus(null);
      // A change of the periodic state makes the node inventory unknown until
      // a debug read started after it lands, so start one now.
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
      // Deleted while the page is open: show the not-found view a page
      // opened after the delete shows, stop the debug reads, and load the
      // operations now so the delete is listed without waiting a tick.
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

  // Refresh, and the read after an action: once a pending read finishes, so
  // it still sees what the action changed.
  const refresh = (showSpinner = false): Promise<boolean> => {
    if (showSpinner) setLoading(true);
    return sandboxReads.next(() => readSandbox(showSpinner));
  };

  useEffect(() => {
    if (!id) return;
    // Any accepted identifier (bare UUID, pod name) moves to the canonical
    // URL before anything loads; the effect then runs again for that URL.
    const ref = parseSandboxRef(safeDecodeURIComponent(id));
    if (ref && ref.publicId !== id) {
      setLocation(`/dashboard/sandboxes/${ref.publicId}`, { replace: true });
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
      // A sandbox that was missing (still being created) loads its debug and
      // operations as soon as it appears, not at the next insight tick.
      // A tick whose read would overlap a pending one skips it.
      const wasMissing = !sandboxRef.current;
      void sandboxReads.poll(() => readSandbox(false))?.then((found) => {
        if (found && wasMissing) void loadInsight(true);
      });
      ticks += 1;
      // A deleted sandbox has no debug record, but its operations still change.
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
        // The sandbox we're viewing is gone — bounce to the list. Refreshing
        // in place would 404 and then the 4 s poll loop would keep hammering
        // 404 until the user navigated away by hand.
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

  if (loading && !sandbox) {
    return (
      <div>
        <Link href="/dashboard/sandboxes"><ArrowLeftOutlined /> Sandboxes</Link>
        <Title level={3} style={{ marginTop: 8 }}>Loading…</Title>
      </div>
    );
  }

  if (error && !sandbox) {
    // A 404 while the sandbox's create operation is still queued or running
    // means it does not exist yet: the 4 s poll keeps reading it and the page
    // shows it as soon as it appears.
    const pendingCreate = errorStatus === 404
      ? operations.find((op) => op.kind === 'create_sandbox' && (op.state === 'queued' || op.state === 'running'))
      : undefined;
    if (pendingCreate) {
      return (
        <div>
          <Link href="/dashboard/sandboxes"><ArrowLeftOutlined /> Sandboxes</Link>
          <Title level={3} style={{ marginTop: 8 }}>Sandbox is being created</Title>
          <Paragraph>
            Its create operation is {pendingCreate.state}. This page keeps checking and shows the sandbox when it appears.
          </Paragraph>
          <Paragraph><code>{safeDecodeURIComponent(id)}</code></Paragraph>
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
        <Link href="/dashboard/sandboxes"><ArrowLeftOutlined /> Sandboxes</Link>
        <Title level={3} style={{ marginTop: 8 }}>{gone ? 'Sandbox not found' : 'Could not load the sandbox'}</Title>
        <Paragraph type="danger">{error}</Paragraph>
        <Paragraph><code>{safeDecodeURIComponent(id)}</code></Paragraph>
        {!gone ? (
          <Button
            icon={<ReloadOutlined />}
            onClick={() => { void refresh(true).then((found) => loadInsight(found)); }}
            style={{ marginBottom: 16 }}
          >
            Retry
          </Button>
        ) : null}
        {operations.length || operationsError ? (
          <>
            {gone && operations.length ? (
              <Paragraph type="secondary">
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
          </>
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
  // Show the snapshots card for every real sandbox, not just ones enrolled
  // in the scheduler. Auto-suspend snapshots from the auto_lifecycle policy
  // accumulate even when `snapshots_enabled` is false, and operators need
  // to see those rows in the DB without dropping to the CLI.
  const showSnapshots = sandbox.resource_type !== 'pool_slot';
  const ownOrg = isOwnOrg(authOrg?.id, sandbox.org_id);

  return (
    <div>
      <Space orientation="vertical" size={16} style={{ width: '100%' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 12, flexWrap: 'wrap' }}>
          <Link href="/dashboard/sandboxes"><ArrowLeftOutlined /> Sandboxes</Link>
          <Title level={3} style={{ margin: 0 }}>
            {sandbox.name || <code>{sandboxLabelOrId(sandbox.id)}</code>}
          </Title>
          <Text code copyable={{ text: sandbox.id }}>{sandbox.id}</Text>
          {statusTag(sandbox.status, sandbox.failure_reason)}
          {sandbox.resource_type === 'pool_slot' ? <Tag color="cyan">Pool slot</Tag> : null}
          {sandbox.resource_type === 'observed_local' ? <Tag>Observed local</Tag> : null}
          {sandbox.volume_encryption ? (
            <Tooltip title="BYOK: this sandbox runs on encrypted volumes keyed to its org's master key">
              <Tag color="geekblue" icon={<LockOutlined />}>encrypted</Tag>
            </Tooltip>
          ) : null}
          <div style={{ marginLeft: 'auto' }}>
            <Space>
              {datadogLogsHref && (
                <Button size="small" href={datadogLogsHref} target="_blank" rel="noreferrer">
                  Datadog logs
                </Button>
              )}
              {datadogDashboardHref && (
                <Button size="small" href={datadogDashboardHref} target="_blank" rel="noreferrer">
                  Debug Dashboard
                </Button>
              )}
              <Button
                size="small"
                icon={<ReloadOutlined />}
                onClick={() => {
                  void refresh(true).then((found) => loadInsight(found));
                }}
                loading={loading}
              >
                Refresh
              </Button>
            </Space>
          </div>
        </div>

        <CollapsibleCard title="Details">
          <Descriptions size="small" column={2}>
            <Descriptions.Item label="ID" contentStyle={{ fontFamily: 'monospace', fontSize: 12 }}>
              <Space size={4}>
                <code>{sandboxLabelOrId(sandbox.id)}</code>
                <Button
                  type="text"
                  size="small"
                  icon={<CopyOutlined />}
                  onClick={() => copyToClipboard(sandbox.id)}
                  aria-label="Copy full ID"
                />
              </Space>
            </Descriptions.Item>
            <Descriptions.Item label="Name">{sandbox.name || '—'}</Descriptions.Item>
            <Descriptions.Item label="Template">{templateDisplay(sandbox)}</Descriptions.Item>
            <Descriptions.Item label="Release tags">{releaseTagsDisplay(sandbox)}</Descriptions.Item>
            <Descriptions.Item label="Runtime">{sandbox.runtime || 'fc'}</Descriptions.Item>
            <Descriptions.Item label="spaced">{spacedVersionDisplay(sandbox)}</Descriptions.Item>
            <Descriptions.Item label="Node">{nodeDisplay(sandbox)}</Descriptions.Item>
            <Descriptions.Item label="Image hash">
              {sandbox.image_hash ? (
                <Text
                  code
                  copyable={{ text: sandbox.image_hash }}
                  ellipsis={{ tooltip: sandbox.image_hash }}
                  style={{ fontSize: 12, maxWidth: '100%' }}
                >
                  {sandbox.image_hash}
                </Text>
              ) : '—'}
            </Descriptions.Item>
            <Descriptions.Item label="PID">{sandbox.pid ?? '—'}</Descriptions.Item>
            <Descriptions.Item label="Disk usage">{formatBytes(sandbox.disk_usage_bytes)}</Descriptions.Item>
            <Descriptions.Item label="Age">{sandbox.age || '—'}</Descriptions.Item>
            <Descriptions.Item label="Uptime">{sandbox.uptime || '—'}</Descriptions.Item>
            <Descriptions.Item label="User">{sandbox.user || '—'}</Descriptions.Item>
            <Descriptions.Item label="Created at">{sandbox.created_at || '—'}</Descriptions.Item>
            <Descriptions.Item label="Org">
              <OrgLink orgId={sandbox.org_id} />
            </Descriptions.Item>
            <Descriptions.Item label="Owner">
              <UserLink userId={sandbox.user_id} />
            </Descriptions.Item>
            {sandbox.pool_template ? (
              <Descriptions.Item label="Pool template">{sandbox.pool_template}</Descriptions.Item>
            ) : null}
            {sandbox.failure_reason ? (
              <Descriptions.Item label="Failure reason" span={2}>
                <Text type="danger">{sandbox.failure_reason}</Text>
              </Descriptions.Item>
            ) : null}
          </Descriptions>
        </CollapsibleCard>

        <Card size="small" title="Controls">
          <ControlButtons sandbox={sandbox} onAction={handleAction} busy={busy} />
        </Card>

        <PlacementCard view={debugView} nowMs={nowMs} />

        <QuarantineCard view={debugView} nowMs={nowMs} />

        <TimelineCard view={debugView} nowMs={nowMs} />

        <OperationsCard
          operations={operations}
          more={operationsMore}
          error={operationsError}
          loaded={operationsLoaded}
          nowMs={nowMs}
        />

        {showSnapshots ? (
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
        ) : null}

        <ResourcesCard view={debugView} nowMs={nowMs} />

        <CollapsibleCard
          title="Network policy"
          extra={(
            <Space>
              <NetworkPolicyGenerationTag
                desired={sandbox.network_policy_generation}
                applied={sandbox.network_policy_status?.observed_generation}
                policyLabel={compactNetworkPolicyLabel(effectivePolicy)}
                desiredSource={sandbox.network_policy_override ? 'override' : 'template'}
                observedSource={sandbox.network_policy_status?.observed_source}
              />
              <Button size="small" onClick={() => setEditingNetwork(true)}>Manage</Button>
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
                : (sandbox.template ? `template (${sandbox.template})` : '—')}
            </Descriptions.Item>
            <Descriptions.Item label="Generation">
              desired {sandbox.network_policy_generation ?? '—'}
              {' / '}
              observed {sandbox.network_policy_status?.observed_generation ?? '—'}
            </Descriptions.Item>
            <Descriptions.Item label="Desired (Postgres)">
              <NetworkPolicyDetails policy={effectivePolicy} />
            </Descriptions.Item>
            <Descriptions.Item label="Observed">
              <NetworkPolicyDetails policy={sandbox.network_policy_status?.observed_network_policy} />
            </Descriptions.Item>
            <Descriptions.Item label="Observed source">
              {sandbox.network_policy_status?.observed_source ?? '—'}
              {sandbox.network_policy_status?.observed_authority
                ? ` / ${sandbox.network_policy_status.observed_authority}`
                : ''}
            </Descriptions.Item>
            <Descriptions.Item label="Observed at">
              {sandbox.network_policy_status?.observed_at ?? '—'}
            </Descriptions.Item>
            {sandbox.network_policy_status?.conditions?.length ? (
              <Descriptions.Item label="Conditions">
                <Space wrap size={4}>
                  {sandbox.network_policy_status.conditions.map((c, idx) => (
                    <Tooltip
                      key={`${c.type}-${idx}`}
                      title={c.message || c.reason || c.type}
                    >
                      <Tag color={c.status === 'True' ? 'green' : c.status === 'False' ? 'red' : 'default'}>
                        {c.type}: {c.status}
                      </Tag>
                    </Tooltip>
                  ))}
                </Space>
              </Descriptions.Item>
            ) : null}
          </Descriptions>
        </CollapsibleCard>

        <ExecCard sandbox={sandbox} />

        <TerminalCard key={sandbox.id} sandbox={sandbox} ownOrg={ownOrg} />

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

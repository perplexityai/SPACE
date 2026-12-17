import {
  quarantineCardShown,
  sectionData,
  sectionError,
  type DebugActiveQuarantine,
  type DebugLifecycle,
  type DebugObserved,
  type DebugPlacement,
  type DebugPod,
  type DebugPort,
  type DebugQuarantine,
  type DebugResources,
  type DebugSection,
  type SandboxDebug,
} from './sandbox-debug.ts';
import type { AutoLifecyclePolicy, NetworkPolicyCondition, PublicOperationRecord, Sandbox } from './types';

// What the sandbox page's attention block and summary say, from the admin
// sandbox row (`GET /v1/sandboxes/{id}`, read every 4 s), the admin debug view
// (`GET /v1/debug/sandbox/{uuid}`, every 20 s) and the sandbox's operations.
// Each function takes the reads as the API sends them and no clock of its
// own; every time it returns is in epoch milliseconds.
//
// The row's `status` and `lifecycle` are one value: the node's last report
// when a node reports the sandbox, otherwise the stored lifecycle
// (`SandboxStateInput::reported_lifecycle`). Only the debug view tells them
// apart: `lifecycle.state` is the stored lifecycle (`sandboxes.lifecycle`)
// and `resources.observed.status` the node's report. Both come from one
// debug read, so the stored lifecycle is compared with that read's report,
// never with the row's status, which is read on another cadence. For the
// same reason the sandbox's node is the row's alone: the debug view, usually
// the older read, adds only the Kubernetes name of that node.

// Every field a server can leave out: an older API sends fewer.
export type SummaryRow = Pick<Sandbox, 'id' | 'status'> & Partial<Omit<Sandbox, 'id' | 'status'>>;

export type SummaryOperation = Pick<
  PublicOperationRecord,
  'id' | 'kind' | 'state' | 'created_at' | 'progress_message' | 'terminal_error_code' | 'terminal_error'
> & Partial<Pick<PublicOperationRecord, 'completed_at' | 'updated_at'>>;

export interface SummaryInput {
  // The last row read that succeeded.
  row: SummaryRow;
  // The error of the newest row read, when it failed after `row` was read.
  rowError: string | null;
  // The newest debug read, or the error of a read that failed whole. Both
  // null while the first read is pending.
  debug: SandboxDebug | null;
  debugError: string | null;
  // The last operations read that succeeded, newest request first, as
  // `getSandboxOperations` returns them; `operationsLoaded` once one has.
  operations: SummaryOperation[];
  operationsLoaded: boolean;
  operationsError: string | null;
}

const ms = (value: string | null | undefined): number | null => {
  if (!value) return null;
  const at = Date.parse(value);
  return Number.isFinite(at) ? at : null;
};

// The debug view's `next_auto_event_at` is Unix seconds.
const secondsToMs = (value: number | null | undefined): number | null =>
  typeof value === 'number' && Number.isFinite(value) && value > 0 ? value * 1000 : null;

const text = (value: string | null | undefined): string | null => {
  const trimmed = value?.trim();
  return trimmed ? trimmed : null;
};

const list = (items: string[]) => items.length <= 1 ? items.join('')
  : `${items.slice(0, -1).join(', ')} and ${items[items.length - 1]}`;

// The debug route reads the sandbox's control-plane row, which a pool slot or
// observed-only sandbox does not have, so it answers them 404.
export const nodeOnly = (row: Pick<SummaryRow, 'resource_type'>) =>
  row.resource_type === 'pool_slot' || row.resource_type === 'observed_local';

// Whether the page shows `target`'s section for this row, and so whether an
// attention line may link to it. The debug view fills the Timeline,
// Quarantine, Pods and Resources sections and has nothing for a row the
// control plane does not hold; a pool slot has no Snapshots card. The page
// renders the Timeline and Snapshots sections by this rule, and for the same
// rows (`nodeOnly`) shows one line in place of the Pods, Ports and Quarantine
// cards.
export function sectionShown(row: Pick<SummaryRow, 'resource_type'>, target: AttentionTarget): boolean {
  switch (target) {
    case 'timeline':
    case 'quarantine':
    case 'pods':
    case 'resources':
      return !nodeOnly(row);
    case 'snapshots':
      return row.resource_type !== 'pool_slot';
    default:
      return true;
  }
}

// ------------------------------------------------------------- debug view

// The debug view as the summary reads it. `read` is false while the first
// read is pending and when it failed whole; a section that failed alone is
// null and named in `unread`.
interface DebugFacts {
  read: boolean;
  lifecycle: DebugLifecycle | null;
  placement: DebugPlacement | null;
  resources: DebugResources | null;
  observed: DebugObserved | null;
  pods: DebugPod[] | null;
  ports: DebugPort[] | null;
  // Undefined when the server sends no quarantine section.
  quarantine: DebugQuarantine | null | undefined;
  unread: UnreadSection[];
  fetchedAtMs: number | null;
}

type DebugSectionName = 'resources' | 'pods' | 'snapshots' | 'ports' | 'timeline' | 'quarantine';

interface UnreadSection {
  section: DebugSectionName;
  error: string;
}

// What each section holds, as the attention block names it. `resources`
// carries the node's report of the sandbox as well as its sizing.
const SECTION_LABELS: Record<DebugSectionName, string> = {
  resources: "the node's report and sizing",
  pods: 'pods',
  snapshots: 'snapshots',
  ports: 'ports',
  timeline: 'the timeline',
  quarantine: 'quarantine',
};

// The lifecycle and placement sections never fail alone: the debug route
// answers an error for the whole read when they cannot be read.
const SECTIONS: DebugSectionName[] = ['resources', 'pods', 'snapshots', 'ports', 'timeline', 'quarantine'];

function debugFacts(debug: SandboxDebug | null): DebugFacts {
  if (!debug) {
    return {
      read: false, lifecycle: null, placement: null, resources: null, observed: null, pods: null, ports: null,
      quarantine: null, unread: [], fetchedAtMs: null,
    };
  }
  const resources = sectionData(debug.resources);
  const unread: UnreadSection[] = [];
  for (const section of SECTIONS) {
    const error = sectionError(debug[section] as DebugSection<unknown> | undefined);
    if (error !== null) unread.push({ section, error });
  }
  return {
    read: true,
    lifecycle: sectionData(debug.lifecycle),
    placement: sectionData(debug.placement),
    resources,
    observed: resources?.observed ?? null,
    pods: sectionData(debug.pods),
    ports: sectionData(debug.ports),
    quarantine: debug.quarantine === undefined ? undefined : sectionData(debug.quarantine),
    unread,
    fetchedAtMs: ms(debug.fetched_at),
  };
}

// ------------------------------------------------------------- operations

const IN_FLIGHT_STATES: ReadonlySet<string> = new Set(['queued', 'running']);
const FINISHED_PROBLEM_STATES: ReadonlySet<string> = new Set(['failed', 'expired', 'canceled']);

// When the operation ended, as its record says; null when it carries neither
// time. Never the request time.
const endMs = (op: SummaryOperation): number | null => ms(op.completed_at) ?? ms(op.updated_at);

// The finished operations that failed, expired or were canceled and that no
// later operation has superseded, in the list's order. A finished operation
// is superseded when an operation requested after it has also ended, at or
// after it; when either end time is unknown, request order decides. Forks run
// outside the sandbox's operation queue, so an operation can end after one
// requested later. The list holds the newest 50 operations by request time,
// so the rule sees only those.
function unsupersededProblems(operations: SummaryOperation[]): SummaryOperation[] {
  return operations.filter((op, index) => {
    if (!FINISHED_PROBLEM_STATES.has(op.state)) return false;
    const end = endMs(op);
    return !operations.slice(0, index).some((later) => {
      if (IN_FLIGHT_STATES.has(later.state)) return false;
      const laterEnd = endMs(later);
      return end === null || laterEnd === null || laterEnd >= end;
    });
  });
}

// What the operation's record says about how it went: the terminal error
// with its code (`error`), or the progress message. The Operations card's
// Result column shows the same.
export function operationResult(
  op: Pick<SummaryOperation, 'terminal_error_code' | 'terminal_error' | 'progress_message'>,
): { text: string; error: boolean } | null {
  const failure = op.terminal_error === null || op.terminal_error === undefined
    ? null
    : typeof op.terminal_error === 'string' ? text(op.terminal_error) : JSON.stringify(op.terminal_error);
  const code = text(op.terminal_error_code);
  if (failure) return { text: code ? `${code}: ${failure}` : failure, error: true };
  if (code) return { text: code, error: true };
  const progress = text(op.progress_message);
  return progress ? { text: progress, error: false } : null;
}

interface InFlightOperation {
  id: string;
  kind: string;
  state: string;
  requestedAtMs: number | null;
  progress: string | null;
}

// ------------------------------------------------------------- auto lifecycle

const CONDITION_WORDS: Record<string, string> = {
  access_idle: 'without access',
  command_idle: 'without a command',
  guest_activity: 'of guest inactivity',
};

// The stored lifecycles the public API reports as running or paused
// (`SandboxLifecycleState::from`), the only ones whose node schedules an
// automatic event. A suspended or stopped row keeps the deadline it had when
// it left its node (`public_sandbox_from_row`).
const RESIDENT_LIFECYCLES: ReadonlySet<string> = new Set(['started', 'paused']);

// The policy in a few words: each condition set's stages in order, "then"
// between stages of one set, "; " between sets, which are timed apart
// (`format_policy`), and the wake sources. "off" only for what the server
// calls disabled: no wake sources, condition sets or stages. Null for a row
// without a policy.
//
// "pause after 5m, then suspend after 1h without access; wakes on access".
function describePolicy(policy: AutoLifecyclePolicy | null | undefined): string | null {
  if (!policy) return null;
  const stages = policy.stages ?? [];
  const wake = Array.from(new Set(policy.wake?.on ?? []));
  const conditionSets = Object.keys(policy.condition_sets ?? {});
  if (!stages.length && !wake.length && !conditionSets.length) return 'off';
  const order: string[] = [];
  const bySet = new Map<string, string[]>();
  for (const stage of stages) {
    if (!bySet.has(stage.condition_set)) {
      bySet.set(stage.condition_set, []);
      order.push(stage.condition_set);
    }
    bySet.get(stage.condition_set)!.push(`${stage.action === 'none' ? 'no action' : stage.action} after ${stage.at}`);
  }
  const parts = order.map((set) => `${bySet.get(set)!.join(', then ')} ${CONDITION_WORDS[set] ?? set}`);
  if (wake.length) parts.push(`wakes on ${wake.join(' or ')}`);
  return parts.length ? parts.join('; ') : 'no stages';
}

// ------------------------------------------------------------- network policy

type ConditionHealth = 'failure' | 'healthy' | 'neutral';

// The conditions the API sends: one it computes, `Reconciled`, `Stale` or
// `Unknown`, always `True`, and the node's `ApplyFailed`, `True` while the
// node's last apply failed (its only writer deletes it once an apply
// succeeds). `Stale` is true after every policy change until the node
// applies it, so it is neither.
export function conditionHealth(condition: Pick<NetworkPolicyCondition, 'type' | 'status'>): ConditionHealth {
  if (condition.status !== 'True') return 'neutral';
  if (condition.type === 'ApplyFailed') return 'failure';
  if (condition.type === 'Reconciled') return 'healthy';
  return 'neutral';
}

// ------------------------------------------------------------- state

type Agreement =
  // A pool slot or observed-only sandbox: a node reports it, and there is no
  // control-plane row, so no stored lifecycle.
  | 'node-only'
  // The debug view, or its report section, is not read.
  | 'unknown'
  // No node reports the sandbox, or its report carries no status.
  | 'no-report'
  | 'same'
  | 'different';

interface NodeSummary {
  id: string;
  label: string;
  role: string | null;
  address: string | null;
  // From the debug placement, only when it places the sandbox on this node.
  k8sNodeName: string | null;
}

interface StateSummary {
  facts: DebugFacts;
  // The row's status, which the header shows.
  status: string | null;
  stored: string | null;
  // The node's report, when the debug view carries one.
  reported: string | null;
  agreement: Agreement;
  // The sandbox's node, as the row names it; null when it names none.
  node: NodeSummary | null;
  targetNode: { id: string; label: string; role: string | null } | null;
  // Where the report came from and when the control plane recorded it.
  reportedBy: { nodeId: string | null; k8sNodeName: string | null; address: string | null } | null;
  // Whether the node that reported is `node`.
  reporterIsNode: boolean;
  reportRecordedAtMs: number | null;
  placement: string | null;
  placementChangedAtMs: number | null;
  inFlight: InFlightOperation[];
  policy: string | null;
  // Shown only while the stored lifecycle of the same read is resident.
  nextAutoEventAtMs: number | null;
}

const shortId = (id: string) => id.slice(0, 8);

function sandboxNode(row: SummaryRow, placement: DebugPlacement | null): NodeSummary | null {
  const rowNodeId = row.active_node_id ?? row.active_node?.id ?? null;
  if (rowNodeId) {
    const node = row.active_node?.id === rowNodeId ? row.active_node : null;
    return {
      id: rowNodeId,
      label: node?.name || node?.address || shortId(rowNodeId),
      role: node?.role ?? null,
      address: node?.address ?? null,
      k8sNodeName: placement?.active_node_id === rowNodeId ? placement.active_k8s_node_name : null,
    };
  }
  return null;
}

export function describeState(input: SummaryInput): StateSummary {
  const { row } = input;
  const facts = debugFacts(input.debug);
  const stored = text(facts.lifecycle?.state);
  const observed = facts.observed;
  const reported = text(observed?.status);
  const agreement: Agreement = nodeOnly(row) ? 'node-only'
    : !facts.read || !facts.lifecycle ? 'unknown'
      : facts.unread.some((u) => u.section === 'resources') ? 'unknown'
        : !reported ? 'no-report'
          : reported === stored ? 'same' : 'different';
  const node = sandboxNode(row, facts.placement);
  const placement = facts.placement;
  // A target is a node the placement itself says the sandbox is not on yet:
  // compared with the same read's active node, since a placed sandbox has its
  // node as both, and with the row's node, which may already name it.
  const targetNode = placement?.target_node_id
    && placement.target_node_id !== placement.active_node_id
    && placement.target_node_id !== node?.id
    ? {
        id: placement.target_node_id,
        label: placement.target_k8s_node_name || placement.target_node_address || shortId(placement.target_node_id),
        role: placement.target_node_role,
      }
    : null;
  return {
    facts,
    status: text(row.status),
    stored,
    reported,
    agreement,
    node,
    targetNode,
    reportedBy: observed
      ? { nodeId: observed.node_id ?? null, k8sNodeName: observed.k8s_node_name ?? null, address: observed.node_address ?? null }
      : null,
    reporterIsNode: !!observed?.node_id && observed.node_id === node?.id,
    reportRecordedAtMs: ms(observed?.observed_at),
    placement: text(placement?.state) ?? text(row.placement),
    placementChangedAtMs: ms(placement?.changed_at),
    inFlight: input.operations
      .filter((op) => IN_FLIGHT_STATES.has(op.state))
      .map((op) => ({ id: op.id, kind: op.kind, state: op.state, requestedAtMs: ms(op.created_at), progress: text(op.progress_message) })),
    policy: nodeOnly(row) ? null : describePolicy(row.auto_lifecycle),
    nextAutoEventAtMs: stored && RESIDENT_LIFECYCLES.has(stored) ? secondsToMs(facts.resources?.next_auto_event_at) : null,
  };
}

// The sentence under the State heading.
export function stateSentence(state: Pick<StateSummary, 'agreement' | 'stored' | 'reported' | 'facts'>): string {
  switch (state.agreement) {
    case 'node-only':
      return 'A node reports this sandbox, and the control plane has no row for it, so it has no stored lifecycle.';
    case 'same':
      return "The node's report matches the stored lifecycle.";
    case 'different':
      return `The control plane stores ${state.stored}; the node last reported ${state.reported}.`;
    case 'no-report':
      return 'No node reports a status for this sandbox, so its status is the stored lifecycle.';
    case 'unknown':
      return state.facts.read
        ? "The node's report could not be read, so the page cannot compare it with the stored lifecycle."
        : "The status is the node's report when a node sends one, otherwise the stored lifecycle; without the debug view the page cannot tell which.";
  }
}

// ------------------------------------------------------------- activity

interface ActivityTime {
  key: 'created_at' | 'last_used_at' | 'last_access_at' | 'last_command_at';
  label: string;
  // Null when the row says none is recorded.
  atMs: number | null;
}

const ACTIVITY: Array<[ActivityTime['key'], string]> = [
  ['created_at', 'Created'],
  ['last_used_at', 'Last used'],
  ['last_access_at', 'Last access'],
  ['last_command_at', 'Last command'],
];

// The row's times, in that order. A field the server does not send is left
// out rather than shown as never. A pool slot or observed-only sandbox has no
// control-plane row, so it has no activity times, only when the node created
// it.
export function activityTimes(row: SummaryRow): ActivityTime[] {
  const keys = nodeOnly(row) ? ACTIVITY.slice(0, 1) : ACTIVITY;
  return keys
    .filter(([key]) => row[key] !== undefined && (key !== 'created_at' || row[key] !== null))
    .map(([key, label]) => ({ key, label, atMs: ms(row[key]) }));
}

// ------------------------------------------------------------- attention

type AttentionLevel = 'error' | 'warning' | 'info';

type AttentionKind =
  | 'failure'
  | 'quarantine'
  | 'operation-failed'
  | 'operation-expired'
  | 'cleanup-failed'
  | 'port-error'
  | 'network-policy'
  | 'row-unread'
  | 'debug-unread'
  | 'operations-unread'
  | 'operation-in-flight'
  | 'operation-canceled';

// Each kind's level and its place within the level; the block lists errors,
// then warnings, then information.
const KINDS: Record<AttentionKind, { level: AttentionLevel; rank: number }> = {
  failure: { level: 'error', rank: 0 },
  quarantine: { level: 'error', rank: 1 },
  'operation-failed': { level: 'error', rank: 2 },
  'operation-expired': { level: 'warning', rank: 0 },
  'cleanup-failed': { level: 'warning', rank: 1 },
  'port-error': { level: 'warning', rank: 2 },
  'network-policy': { level: 'warning', rank: 3 },
  'row-unread': { level: 'warning', rank: 4 },
  'debug-unread': { level: 'warning', rank: 5 },
  'operations-unread': { level: 'warning', rank: 6 },
  'operation-in-flight': { level: 'info', rank: 0 },
  'operation-canceled': { level: 'info', rank: 1 },
};

const LEVEL_ORDER: Record<AttentionLevel, number> = { error: 0, warning: 1, info: 2 };

// The page section that holds an item's detail.
export type AttentionTarget = 'state' | 'operations' | 'timeline' | 'quarantine' | 'pods' | 'snapshots' | 'resources' | 'network-policy';

// The sandbox page's tabs; the page keeps the open one in `?tab=`.
export type SandboxTab = 'overview' | 'terminal' | 'snapshots' | 'policy';

const SECTION_TABS: Record<AttentionTarget, SandboxTab> = {
  state: 'overview',
  operations: 'overview',
  timeline: 'overview',
  quarantine: 'overview',
  pods: 'overview',
  resources: 'overview',
  snapshots: 'snapshots',
  'network-policy': 'policy',
};

// The tab that holds `target`'s section, which a line's link opens before it
// scrolls to the section. Whether the section is rendered at all is
// `sectionShown`.
export const sectionTab = (target: AttentionTarget): SandboxTab => SECTION_TABS[target];

export interface AttentionItem {
  kind: AttentionKind;
  level: AttentionLevel;
  title: string;
  detail: string | null;
  // When the fact was stated, if the API says.
  atMs: number | null;
  // A quarantine's next action and when it is due.
  next?: { action: string; afterMs: number | null };
  target: AttentionTarget | null;
}

type Fact = Omit<AttentionItem, 'level'>;

const SECTION_TARGETS: Record<DebugSectionName, AttentionTarget> = {
  resources: 'state',
  pods: 'pods',
  snapshots: 'snapshots',
  ports: 'resources',
  timeline: 'timeline',
  quarantine: 'quarantine',
};

// The quarantine line: an open episode with its reason and next action, or,
// when the stored lifecycle or the status is `quarantined` without one to
// show, why there is none: a sandbox only a node reports has no control-plane
// row to hold one; the debug view, which holds it, is still being read (no
// view and no error yet) or could not be read; the server sends no quarantine
// section; that section could not be read; or it lists no open episode. It
// links to the Quarantine card when the card has something to show and the
// page renders it (`sectionShown`).
function quarantineFact(input: SummaryInput, state: StateSummary): Fact | null {
  const { facts } = state;
  const quarantine = facts.quarantine;
  const active: DebugActiveQuarantine | null = quarantine?.active ?? null;
  const quarantined = !!quarantine && (quarantine.quarantined || !!active);
  if (!quarantined && state.stored !== 'quarantined' && state.status !== 'quarantined') return null;
  const target = quarantineCardShown(input.debug, input.debugError !== null) ? 'quarantine' : null;
  if (active) {
    return {
      kind: 'quarantine',
      title: `Quarantined: ${active.reason_code}${active.reason_message ? `: ${active.reason_message}` : ''}`,
      detail: text(active.last_error) ? `Last error: ${text(active.last_error)}` : null,
      atMs: ms(active.entered_at),
      next: { action: active.next_action, afterMs: ms(active.next_action_after) },
      target,
    };
  }
  const detail = nodeOnly(input.row)
    ? 'A node reports this sandbox quarantined; the control plane has no row for it, so it holds no quarantine detail.'
    : `The ${state.stored === 'quarantined' ? 'stored lifecycle' : 'status'} is quarantined; ${
      !facts.read
        ? `the debug view, which holds its quarantine detail, ${input.debugError === null ? 'is being read' : 'was not read'}`
        : quarantine === undefined ? 'this API sends no quarantine detail'
          : quarantine === null ? 'its quarantine detail could not be read'
            : 'the API lists no open quarantine episode'}.`;
  return { kind: 'quarantine', title: 'Quarantined', detail, atMs: null, target };
}

// Everything the reads state that an operator should look at first, most
// severe first. Built only from what the API says: nothing here is a
// threshold of the console's own, and a sandbox with nothing to report
// yields an empty list.
//
// - failure: the row's failure reason, or a stored lifecycle or status of
//   `failed` without one;
// - quarantine (`quarantineFact`);
// - each unsuperseded finished operation (`unsupersededProblems`) that failed
//   (error), expired (warning) or was canceled (information, since someone
//   or something chose to end it); operations still `queued` or `running`
//   are information;
// - the node reporting `cleanup_failed`: a teardown owns the row and its last
//   attempt failed; it is retried;
// - ports with a `last_error`;
// - the node's `ApplyFailed` network-policy condition (`conditionHealth`);
// - a row read, debug view (or sections of it) or operations read that
//   failed; a pool slot or observed-only sandbox has no debug view to read.
export function attention(input: SummaryInput): AttentionItem[] {
  const state = describeState(input);
  const { facts } = state;
  const { row } = input;
  const rowless = nodeOnly(row);
  const found: Fact[] = [];

  const failureReason = text(row.failure_reason);
  const failed = state.status === 'failed' || state.stored === 'failed';
  if (failureReason) {
    found.push({ kind: 'failure', title: `${failed ? 'Failed' : 'Failure reason'}: ${failureReason}`, detail: null, atMs: null, target: 'timeline' });
  } else if (failed) {
    found.push({
      kind: 'failure',
      title: 'Failed',
      detail: `The ${state.stored === 'failed' ? 'stored lifecycle' : 'status'} is failed; the API reports no failure reason.`,
      atMs: null,
      target: 'timeline',
    });
  }

  const quarantine = quarantineFact(input, state);
  if (quarantine) found.push(quarantine);

  for (const op of unsupersededProblems(input.operations)) {
    const kind: AttentionKind = op.state === 'failed' ? 'operation-failed' : op.state === 'expired' ? 'operation-expired' : 'operation-canceled';
    found.push({
      kind,
      title: `Operation ${op.state}: ${op.kind}`,
      detail: operationResult(op)?.text ?? null,
      atMs: endMs(op),
      target: 'operations',
    });
  }

  // The node's report when the debug view carries it, otherwise the row's
  // status, which is the node's report whenever a node sends one.
  const nodeStatus = facts.read && !facts.unread.some((u) => u.section === 'resources') ? state.reported : state.status;
  if (nodeStatus === 'cleanup_failed') {
    found.push({
      kind: 'cleanup-failed',
      title: 'Cleanup failed',
      detail: 'A teardown owns this sandbox and its last attempt failed; the node retries it.',
      atMs: null,
      target: 'state',
    });
  }

  const brokenPorts = (facts.ports ?? []).filter((port) => text(port.last_error));
  if (brokenPorts.length) {
    const first = brokenPorts[0];
    // No time: `last_observed_at` stays as it was when a failure carries no
    // bridge observation, so it is not when the error happened.
    found.push({
      kind: 'port-error',
      title: brokenPorts.length === 1
        ? `Port ${first.guest_port}/${first.protocol}: ${text(first.last_error)}`
        : `${brokenPorts.length} ports report errors: ${list(brokenPorts.map((p) => `${p.guest_port}/${p.protocol}`))}`,
      detail: brokenPorts.length === 1 ? null : `${first.guest_port}/${first.protocol}: ${text(first.last_error)}`,
      atMs: null,
      target: 'resources',
    });
  }

  const applyFailed = (row.network_policy_status?.conditions ?? []).find((c) => conditionHealth(c) === 'failure');
  if (applyFailed) {
    // `last_transition_at` moves only when the condition's status changes, so
    // it is when the node's applies began to fail.
    found.push({
      kind: 'network-policy',
      title: 'The node could not apply the network policy',
      detail: text(applyFailed.message) ?? text(applyFailed.reason),
      atMs: ms(applyFailed.last_transition_at),
      target: 'network-policy',
    });
  }

  if (input.rowError) {
    found.push({
      kind: 'row-unread',
      title: `Could not read the sandbox: ${input.rowError}`,
      detail: 'The status, node, times and enabled actions shown are from the last read that succeeded.',
      atMs: null,
      target: null,
    });
  }

  if (input.debugError && !rowless) {
    found.push({
      kind: 'debug-unread',
      title: `Could not read the debug view: ${input.debugError}`,
      detail: "The stored lifecycle, the node's report, pods, ports and quarantine are not known; the summary shows the sandbox row alone.",
      atMs: null,
      target: null,
    });
  } else if (facts.unread.length) {
    found.push({
      kind: 'debug-unread',
      title: `Could not read ${list(facts.unread.map((u) => SECTION_LABELS[u.section]))}`,
      detail: Array.from(new Set(facts.unread.map((u) => u.error))).join(' · '),
      atMs: null,
      target: SECTION_TARGETS[facts.unread[0].section],
    });
  }

  if (input.operationsError) {
    found.push({
      kind: 'operations-unread',
      title: `Could not read the operations: ${input.operationsError}`,
      detail: input.operationsLoaded ? 'The operations shown are from the last read that succeeded.' : null,
      atMs: null,
      target: 'operations',
    });
  }

  for (const op of state.inFlight) {
    found.push({
      kind: 'operation-in-flight',
      title: `${op.kind} is ${op.state}`,
      detail: op.progress,
      atMs: op.requestedAtMs,
      target: 'operations',
    });
  }

  const rank = (item: Fact) => LEVEL_ORDER[KINDS[item.kind].level] * 100 + KINDS[item.kind].rank;
  // A stable sort keeps each kind's lines in the order they were added. A
  // line links only to a section the page renders for this row.
  return found
    .sort((a, b) => rank(a) - rank(b))
    .map((item) => ({
      ...item,
      level: KINDS[item.kind].level,
      target: item.target && sectionShown(row, item.target) ? item.target : null,
    }));
}

// The block's title: "Needs attention" when anything is an error or a
// warning, "In progress" when only operations in flight are listed.
export function attentionTitle(items: Pick<AttentionItem, 'kind' | 'level'>[]): string {
  if (items.some((item) => item.level !== 'info')) return 'Needs attention';
  return items.every((item) => item.kind === 'operation-in-flight') ? 'In progress' : 'Note';
}

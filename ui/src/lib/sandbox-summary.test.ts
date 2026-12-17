import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  activityTimes,
  attention,
  attentionTitle,
  conditionHealth,
  describeState,
  operationResult,
  sectionShown,
  sectionTab,
  stateSentence,
  type SummaryInput,
  type SummaryOperation,
  type SummaryRow,
} from './sandbox-summary.ts';
import type { SandboxDebug } from './sandbox-debug.ts';

const NODE = '7d0c2a4e-1f3b-4c5d-8e9f-0a1b2c3d4e5f';
const OTHER_NODE = '2b8e6f10-3c4d-4e5f-9a0b-1c2d3e4f5a6b';
const SANDBOX = 'sbx_5f1e2d3c-4b5a-4968-8776-655443322110';

// The status the row carries: the control plane's stored copy, which its
// only writer resets to empty.
const EMPTY_AUTO_STATUS = {
  conditions: {}, last_access_at: null, last_command_at: null, next_auto_event_at: null, open_activity_leases: 0,
  last_auto_transition: null, last_auto_transition_at: null, last_auto_error: null,
};
const RECONCILED = { type: 'Reconciled', status: 'True', reason: 'ObservedSourceAndGenerationMatch', message: null, last_transition_at: null };
const STALE = { type: 'Stale', status: 'True', reason: 'ObservedSourceOrGenerationDiffers', message: null, last_transition_at: null };
const UNKNOWN = { type: 'Unknown', status: 'True', reason: 'NoObservedGeneration', message: null, last_transition_at: null };
const APPLY_FAILED = { type: 'ApplyFailed', status: 'True', reason: 'ReconcileFailed', message: 'nft refused the ruleset', last_transition_at: '2026-12-16T08:00:00Z' };
const ACCESS_POLICY = {
  wake: { on: ['access' as const] },
  condition_sets: { access_idle: { kind: 'inactivity' as const, activity_source: 'access' as const } },
  stages: [{ condition_set: 'access_idle' as const, at: '30m', action: 'suspend' as const }],
};

function row(overrides: Partial<SummaryRow> = {}): SummaryRow {
  return {
    id: SANDBOX,
    resource_type: 'sandbox',
    status: 'started',
    lifecycle: 'started',
    placement: 'on_node',
    active_node_id: NODE,
    active_node: { id: NODE, name: 'ip-10-0-1-17.example.internal', role: 'worker', address: '10.0.1.17', managed_by: 'k8s' },
    failure_reason: null,
    created_at: '2026-12-01T10:00:00Z',
    updated_at: '2026-12-16T09:00:00Z',
    last_used_at: '2026-12-16T08:59:00Z',
    last_access_at: '2026-12-16T08:58:00Z',
    last_command_at: '2026-12-16T08:57:00Z',
    auto_lifecycle: ACCESS_POLICY,
    auto_lifecycle_status: EMPTY_AUTO_STATUS,
    network_policy_status: { conditions: [RECONCILED] } as never,
    ...overrides,
  };
}

// A row a node reports with no control-plane row, as
// `observed_only_sandbox_response` builds it.
function nodeOnlyRow(resource_type: 'pool_slot' | 'observed_local', overrides: Partial<SummaryRow> = {}): SummaryRow {
  return {
    id: SANDBOX, resource_type, status: 'started', lifecycle: 'started', placement: 'observed', active_node_id: null, active_node: null,
    runtime: null, user_id: null, org_id: null, created_at: '2026-12-16T06:00:00Z', last_used_at: null, last_access_at: null,
    last_command_at: null, auto_lifecycle: null, auto_lifecycle_status: null, failure_reason: null, ...overrides,
  };
}

const LIFECYCLE = {
  state: 'started', managed_by: 'k8s', name: null, user_id: null, org_id: null,
  last_used_at: null, created_at: '2026-12-01T10:00:00Z', updated_at: '2026-12-16T09:00:00Z',
};

function debug(overrides: Partial<Record<keyof SandboxDebug, unknown>> = {}, observed: Record<string, unknown> | null = {}, resources: Record<string, unknown> = {}): SandboxDebug {
  return {
    sandbox_id: SANDBOX.replace('sbx_', ''),
    fetched_at: '2026-12-16T09:00:10Z',
    lifecycle: LIFECYCLE,
    placement: {
      state: 'on_node', active_node_id: NODE, active_node_address: '10.0.1.17', active_node_role: 'worker',
      active_k8s_node_name: 'ip-10-0-1-17.example.internal', target_node_id: NODE, target_node_address: '10.0.1.17',
      target_node_role: 'worker', target_k8s_node_name: 'ip-10-0-1-17.example.internal', changed_at: '2026-12-16T08:00:00Z',
    },
    resources: {
      template_id: 'base', content_hash: null, vcpu: 2, memory_mib: 2048, disk_mib: 8192, env: {}, metadata: {},
      next_auto_event_at: 1_797_000_000, network_policy_generation: 1, snapshots_enabled_desired: false,
      observed: observed === null ? null : {
        node_id: NODE, k8s_node_name: 'ip-10-0-1-17.example.internal', status: 'started', pid: 41, namespace: null,
        uptime: '1h', image_hash: null, disk_usage_bytes: null, failure_reason: null, network_tx_bytes: 0,
        network_rx_bytes: 0, missing_publish_count: 0, network_policy_authority: null, auto_lifecycle_authority: null,
        observed_at: '2026-12-16T09:00:05Z', ...observed,
      },
      ...resources,
    },
    pods: [],
    snapshots: { snapshots: [], inventory: [] },
    quarantine: { quarantined: false, active: null, history: [] },
    ports: [],
    timeline: [],
    ...overrides,
  } as SandboxDebug;
}

function op(id: string, kind: string, state: SummaryOperation['state'], createdAt: string, extra: Partial<SummaryOperation> = {}): SummaryOperation {
  return { id, kind, state, created_at: createdAt, progress_message: '', terminal_error_code: null, terminal_error: null, ...extra };
}

function input(overrides: Partial<SummaryInput> = {}): SummaryInput {
  return {
    row: row(), rowError: null, debug: debug(), debugError: null, operations: [], operationsLoaded: true, operationsError: null,
    ...overrides,
  };
}

const kinds = (i: SummaryInput) => attention(i).map((item) => item.kind);
const failedSection = (error: string) => ({ error, data: null });
// The suspend write sets the lifecycle, `placement = 'unplaced'` and
// `active_node_id = NULL` in one statement, so a suspended read places the
// sandbox on no node. It keeps the node as the target, where a wake goes back
// to the local snapshot.
const UNPLACED = {
  state: 'unplaced', active_node_id: null, active_node_address: null, active_node_role: null, active_k8s_node_name: null,
  target_node_id: NODE, target_node_address: '10.0.1.17', target_node_role: 'worker', target_k8s_node_name: 'ip-10-0-1-17.example.internal',
  changed_at: '2026-12-15T07:00:00Z',
};
const withLifecycle = (state: string, overrides: Partial<Record<keyof SandboxDebug, unknown>> = {}, observed: Record<string, unknown> | null = {}) =>
  debug({ lifecycle: { ...LIFECYCLE, state }, ...(state === 'suspended' ? { placement: UNPLACED, pods: [] } : {}), ...overrides }, observed);
const SUSPENDED_ROW = { status: 'suspended', lifecycle: 'suspended', placement: 'unplaced', active_node_id: null, active_node: null, runtime: null, pid: null };

const ACTIVE_QUARANTINE = {
  quarantine_id: 'a1b2c3d4-e5f6-4a07-8b18-c29d3e4f5a60', entered_at: '2026-12-16T07:00:00Z', updated_at: '2026-12-16T08:00:00Z',
  entered_from_lifecycle: 'restoring', source: 'sbx_manager', reason_code: 'restore_snapshot_load_failed',
  reason_message: 'the snapshot memory file failed its checksum', next_action: 'requires_operator_attention', next_action_after: null,
  attempt_count: 2, last_error: 'checksum mismatch in memory file', last_observed_node_id: null,
};
const HISTORY_EVENT = {
  id: 'e0', quarantine_id: ACTIVE_QUARANTINE.quarantine_id, occurred_at: '2026-12-10T07:00:00Z', source: 'sbx_manager',
  action: 'recovered_to_started', reason_code: 'pause_failed', message: null, next_action: null, error: null,
};

// ------------------------------------------------------------- none

test('a healthy sandbox needs no attention', () => {
  assert.deepEqual(attention(input({ operations: [op('o1', 'create_sandbox', 'succeeded', '2026-12-01T10:00:00Z')] })), []);
});

// ------------------------------------------------------------- network policy

test('each network-policy condition the server sends is read as the server means it', () => {
  assert.equal(conditionHealth(RECONCILED), 'healthy');
  assert.equal(conditionHealth(STALE), 'neutral');
  assert.equal(conditionHealth(UNKNOWN), 'neutral');
  assert.equal(conditionHealth(APPLY_FAILED), 'failure');
  // The rule reads the status too: only a true ApplyFailed is a failure.
  assert.equal(conditionHealth({ type: 'ApplyFailed', status: 'False' }), 'neutral');
  assert.equal(conditionHealth({ type: 'Reconciled', status: 'False' }), 'neutral');
});

test('Stale, Unknown and Reconciled raise nothing', () => {
  for (const condition of [RECONCILED, STALE, UNKNOWN]) {
    assert.deepEqual(kinds(input({ row: row({ network_policy_status: { conditions: [condition] } as never }) })), []);
  }
});

test("the node's failed apply is a warning, with its message and when the failure began", () => {
  const items = attention(input({ row: row({ network_policy_status: { conditions: [APPLY_FAILED, STALE] } as never }) }));
  assert.deepEqual(items.map((i) => [i.kind, i.level, i.title, i.detail, i.target]), [
    ['network-policy', 'warning', 'The node could not apply the network policy', 'nft refused the ruleset', 'network-policy'],
  ]);
  assert.equal(items[0].atMs, Date.parse('2026-12-16T08:00:00Z'));
});

test('an ApplyFailed condition without a message is described by its reason', () => {
  const items = attention(input({ row: row({ network_policy_status: { conditions: [{ ...APPLY_FAILED, message: null }] } as never }) }));
  assert.equal(items[0].detail, 'ReconcileFailed');
});

// ------------------------------------------------------------- failure

test('a failure reason alone links to the timeline', () => {
  const [item, ...rest] = attention(input({ row: row({ failure_reason: 'guest kernel panic' }) }));
  assert.deepEqual(rest, []);
  assert.deepEqual([item.kind, item.level, item.title, item.target], ['failure', 'error', 'Failure reason: guest kernel panic', 'timeline']);
});

test('a failed sandbox without a reason says whether the stored lifecycle or the status is failed', () => {
  const stored = attention(input({ row: row({ status: 'failed' }), debug: withLifecycle('failed') }))[0];
  assert.match(stored.detail ?? '', /^The stored lifecycle is failed; the API reports no failure reason\.$/);
  const status = attention(input({ row: row({ status: 'failed' }), debug: null, debugError: 'Not Found' }))[0];
  assert.match(status.detail ?? '', /^The status is failed; the API reports no failure reason\.$/);
  assert.equal(attention(input({ row: row({ status: 'failed', failure_reason: 'restore timed out' }) }))[0].title, 'Failed: restore timed out');
});

test('a failed pool slot or observed-only sandbox has no timeline to link to', () => {
  for (const kind of ['pool_slot', 'observed_local'] as const) {
    const items = attention(input({ row: nodeOnlyRow(kind, { status: 'failed', failure_reason: 'guest kernel panic' }), debug: null, debugError: 'sandbox_not_found' }));
    assert.deepEqual(items.map((i) => [i.kind, i.title, i.target]), [['failure', 'Failed: guest kernel panic', null]]);
  }
});

// ------------------------------------------------------------- quarantine

test('an open quarantine shows its reason, next action and last error, and links to its card', () => {
  const items = attention(input({ row: row({ status: 'quarantined' }), debug: withLifecycle('quarantined', { quarantine: { quarantined: true, active: ACTIVE_QUARANTINE, history: [] } }, null) }));
  assert.deepEqual(items.map((i) => i.kind), ['quarantine']);
  assert.equal(items[0].title, 'Quarantined: restore_snapshot_load_failed: the snapshot memory file failed its checksum');
  assert.deepEqual(items[0].next, { action: 'requires_operator_attention', afterMs: null });
  assert.equal(items[0].detail, 'Last error: checksum mismatch in memory file');
  assert.equal(items[0].target, 'quarantine');
});

test('each reason a quarantined sandbox has no episode to show, and whether the card is there to link to', () => {
  const quarantined = (i: SummaryInput) => attention(i).find((item) => item.kind === 'quarantine')!;
  const nodeOnly = quarantined(input({ row: nodeOnlyRow('observed_local', { status: 'quarantined' }), debug: null, debugError: 'sandbox_not_found' }));
  assert.equal(nodeOnly.detail, 'A node reports this sandbox quarantined; the control plane has no row for it, so it holds no quarantine detail.');
  assert.equal(nodeOnly.target, null);
  const unread = quarantined(input({ row: row({ status: 'quarantined' }), debug: null, debugError: 'Not Found' }));
  assert.equal(unread.detail, 'The status is quarantined; the debug view, which holds its quarantine detail, was not read.');
  assert.equal(unread.target, null);
  // The first debug read is still on its way: no view and no error yet.
  const pending = quarantined(input({ row: row({ status: 'quarantined' }), debug: null, debugError: null }));
  assert.equal(pending.detail, 'The status is quarantined; the debug view, which holds its quarantine detail, is being read.');
  assert.equal(pending.target, null);
  const noSection = withLifecycle('quarantined', {}, null);
  delete (noSection as Partial<SandboxDebug>).quarantine;
  const absent = quarantined(input({ debug: noSection }));
  assert.equal(absent.detail, 'The stored lifecycle is quarantined; this API sends no quarantine detail.');
  assert.equal(absent.target, null);
  const failed = quarantined(input({ debug: withLifecycle('quarantined', { quarantine: failedSection('statement timeout') }, null) }));
  assert.equal(failed.detail, 'The stored lifecycle is quarantined; its quarantine detail could not be read.');
  assert.equal(failed.target, 'quarantine');
  const none = quarantined(input({ debug: withLifecycle('quarantined', {}, null) }));
  assert.equal(none.detail, 'The stored lifecycle is quarantined; the API lists no open quarantine episode.');
  assert.equal(none.target, null);
  const history = quarantined(input({ debug: withLifecycle('quarantined', { quarantine: { quarantined: false, active: null, history: [HISTORY_EVENT] } }, null) }));
  assert.equal(history.target, 'quarantine');
});

// ------------------------------------------------------------- operations

test('the newest finished operation failed: one line, dated by when it ended', () => {
  const items = attention(input({
    operations: [
      op('o2', 'suspend_sandbox', 'failed', '2026-12-16T08:00:00Z', { terminal_error_code: 'node_unreachable', terminal_error: 'no answer', completed_at: '2026-12-16T08:01:00Z' }),
      op('o1', 'create_sandbox', 'succeeded', '2026-12-01T10:00:00Z', { completed_at: '2026-12-01T10:00:30Z' }),
    ],
  }));
  assert.deepEqual(items.map((i) => [i.kind, i.title, i.detail, i.atMs]), [
    ['operation-failed', 'Operation failed: suspend_sandbox', 'node_unreachable: no answer', Date.parse('2026-12-16T08:01:00Z')],
  ]);
});

test('an expired operation is a warning, a canceled one information', () => {
  const expired = attention(input({ operations: [op('o1', 'restore_sandbox', 'expired', '2026-12-16T08:00:00Z')] }));
  assert.deepEqual(expired.map((i) => [i.kind, i.level, i.title]), [['operation-expired', 'warning', 'Operation expired: restore_sandbox']]);
  const canceled = attention(input({ operations: [op('o1', 'restore_sandbox', 'canceled', '2026-12-16T08:00:00Z')] }));
  assert.deepEqual(canceled.map((i) => [i.kind, i.level, i.title]), [['operation-canceled', 'info', 'Operation canceled: restore_sandbox']]);
});

test('a retry that ended after the failure supersedes it', () => {
  assert.deepEqual(kinds(input({
    operations: [
      op('o2', 'resume_sandbox', 'succeeded', '2026-12-16T09:00:00Z', { completed_at: '2026-12-16T09:00:20Z' }),
      op('o1', 'resume_sandbox', 'failed', '2026-12-16T08:00:00Z', { completed_at: '2026-12-16T08:00:20Z' }),
    ],
  })), []);
});

test('a later-requested operation that ended at the same moment supersedes the failure', () => {
  assert.deepEqual(kinds(input({
    operations: [
      op('o2', 'resume_sandbox', 'succeeded', '2026-12-16T09:00:00Z', { completed_at: '2026-12-16T09:00:20Z' }),
      op('o1', 'fork_sandbox', 'failed', '2026-12-16T08:59:00Z', { completed_at: '2026-12-16T09:00:20Z' }),
    ],
  })), []);
});

test('several unsuperseded problems are each listed', () => {
  const items = attention(input({
    operations: [
      op('o2', 'restore_sandbox', 'failed', '2026-12-16T09:00:00Z', { completed_at: '2026-12-16T09:00:10Z' }),
      op('o1', 'fork_sandbox', 'failed', '2026-12-16T08:59:00Z', { completed_at: '2026-12-16T09:05:00Z' }),
    ],
  }));
  assert.deepEqual(items.map((i) => i.title), ['Operation failed: restore_sandbox', 'Operation failed: fork_sandbox']);
});

test('a retry still in flight leaves the failure listed', () => {
  const items = attention(input({
    operations: [
      op('o3', 'suspend_sandbox', 'queued', '2026-12-16T09:01:00Z'),
      op('o2', 'suspend_sandbox', 'failed', '2026-12-16T09:00:00Z', { completed_at: '2026-12-16T09:00:30Z' }),
      op('o1', 'create_sandbox', 'succeeded', '2026-12-01T10:00:00Z', { completed_at: '2026-12-01T10:00:30Z' }),
    ],
  }));
  assert.deepEqual(items.map((i) => i.kind), ['operation-failed', 'operation-in-flight']);
});

test('a fork that failed after a later-requested operation succeeded is listed', () => {
  const items = attention(input({
    operations: [
      op('o2', 'resume_sandbox', 'succeeded', '2026-12-16T09:00:00Z', { completed_at: '2026-12-16T09:00:20Z' }),
      op('o1', 'fork_sandbox', 'failed', '2026-12-16T08:59:00Z', { completed_at: '2026-12-16T09:05:00Z', terminal_error: 'snapshot upload failed' }),
    ],
  }));
  assert.deepEqual(items.map((i) => [i.kind, i.title]), [['operation-failed', 'Operation failed: fork_sandbox']]);
});

test('a quick failure is not hidden by an older fork that succeeded later', () => {
  const items = attention(input({
    operations: [
      op('o2', 'restore_sandbox', 'failed', '2026-12-16T09:00:00Z', { completed_at: '2026-12-16T09:00:10Z' }),
      op('o1', 'fork_sandbox', 'succeeded', '2026-12-16T08:59:00Z', { completed_at: '2026-12-16T09:05:00Z' }),
    ],
  }));
  assert.deepEqual(items.map((i) => [i.kind, i.title]), [['operation-failed', 'Operation failed: restore_sandbox']]);
});

test('an operation ends at completed_at, else updated_at; without either, request order decides and no time is shown', () => {
  const byUpdate = attention(input({ operations: [op('o1', 'stop_sandbox', 'failed', '2026-12-16T08:00:00Z', { updated_at: '2026-12-16T08:02:00Z' })] }));
  assert.equal(byUpdate[0].atMs, Date.parse('2026-12-16T08:02:00Z'));
  const unknownEnd = attention(input({ operations: [op('o1', 'stop_sandbox', 'failed', '2026-12-16T08:00:00Z')] }));
  assert.equal(unknownEnd[0].atMs, null);
  // The later-requested success has no end time: request order decides.
  assert.deepEqual(kinds(input({
    operations: [
      op('o2', 'start_sandbox', 'succeeded', '2026-12-16T09:00:00Z'),
      op('o1', 'stop_sandbox', 'failed', '2026-12-16T08:00:00Z', { completed_at: '2026-12-16T08:00:10Z' }),
    ],
  })), []);
});

test('an operation state the console does not know is finished, not a problem, and supersedes an earlier failure', () => {
  assert.deepEqual(kinds(input({
    operations: [
      op('o2', 'resume_sandbox', 'superseded' as SummaryOperation['state'], '2026-12-16T09:00:00Z', { completed_at: '2026-12-16T09:00:20Z' }),
      op('o1', 'resume_sandbox', 'failed', '2026-12-16T08:00:00Z', { completed_at: '2026-12-16T08:00:20Z' }),
    ],
  })), []);
});

test('an operation result is its terminal error with its code, else the code, else the progress message', () => {
  assert.deepEqual(operationResult({ terminal_error_code: 'x', terminal_error: { reason: 'y' }, progress_message: 'z' }), { text: 'x: {"reason":"y"}', error: true });
  assert.deepEqual(operationResult({ terminal_error_code: 'x', terminal_error: null, progress_message: 'z' }), { text: 'x', error: true });
  assert.deepEqual(operationResult({ terminal_error_code: null, terminal_error: null, progress_message: 'capturing the snapshot' }), { text: 'capturing the snapshot', error: false });
  assert.equal(operationResult({ terminal_error_code: null, terminal_error: null, progress_message: '  ' }), null);
});

test('an operation in flight is information, newest first, with its progress message', () => {
  const items = attention(input({
    operations: [
      op('o3', 'suspend_sandbox', 'running', '2026-12-16T09:00:00Z', { progress_message: 'capturing the snapshot' }),
      op('o2', 'update_sandbox', 'queued', '2026-12-16T08:59:00Z'),
    ],
  }));
  assert.deepEqual(items.map((i) => [i.kind, i.level, i.title, i.detail, i.atMs]), [
    ['operation-in-flight', 'info', 'suspend_sandbox is running', 'capturing the snapshot', Date.parse('2026-12-16T09:00:00Z')],
    ['operation-in-flight', 'info', 'update_sandbox is queued', null, Date.parse('2026-12-16T08:59:00Z')],
  ]);
});

test('a failed operations read says the operations shown are from the last read that succeeded, and comes before those in flight', () => {
  const items = attention(input({ operationsError: 'Not Found', operations: [op('o1', 'suspend_sandbox', 'running', '2026-12-16T09:00:00Z')] }));
  assert.deepEqual(items.map((i) => i.kind), ['operations-unread', 'operation-in-flight']);
  assert.equal(items[0].detail, 'The operations shown are from the last read that succeeded.');
  assert.equal(attention(input({ operationsError: 'Not Found', operationsLoaded: false }))[0].detail, null);
});

// ------------------------------------------------------------- cleanup and ports

test("the node reporting cleanup_failed is a warning, from the debug view's report or the row's status", () => {
  const fromDebug = attention(input({ debug: debug({}, { status: 'cleanup_failed' }) }));
  assert.deepEqual(fromDebug.map((i) => [i.kind, i.level, i.target]), [['cleanup-failed', 'warning', 'state']]);
  assert.deepEqual(kinds(input({ row: row({ status: 'cleanup_failed' }), debug: null, debugError: 'Not Found' })), ['cleanup-failed', 'debug-unread']);
  assert.deepEqual(kinds(input({ debug: debug({}, { status: 'cleanup_required' }) })), []);
  const resourcesUnread = attention(input({ row: row({ status: 'cleanup_failed' }), debug: debug({ resources: failedSection('timeout') }) }));
  assert.deepEqual(resourcesUnread.map((i) => i.kind), ['cleanup-failed', 'debug-unread']);
});

test('ports with a last error carry no time: one names its error, several are counted', () => {
  const port = (guest_port: number, last_error: string | null) => ({
    protocol: 'tcp', guest_port, visibility: 'private', source: 'api', desired_state: 'open', apply_state: last_error ? 'failed' : 'applied',
    last_error, last_observed_at: '2026-12-16T08:30:00Z',
  });
  const one = attention(input({ debug: debug({ ports: [port(8080, 'bind refused'), port(3000, null)] }) }));
  assert.deepEqual(one.map((i) => [i.kind, i.title, i.atMs]), [['port-error', 'Port 8080/tcp: bind refused', null]]);
  const two = attention(input({ debug: debug({ ports: [port(8080, 'bind refused'), port(3000, 'no route')] }) }));
  assert.equal(two[0].title, '2 ports report errors: 8080/tcp and 3000/tcp');
});

// ------------------------------------------------------------- reads that failed

test('a failed row read is a warning ahead of a failed debug read', () => {
  const items = attention(input({ rowError: 'timed out', debug: null, debugError: 'Internal server error' }));
  assert.deepEqual(items.map((i) => [i.kind, i.title, i.target]), [
    ['row-unread', 'Could not read the sandbox: timed out', null],
    ['debug-unread', 'Could not read the debug view: Internal server error', null],
  ]);
  assert.equal(items[0].detail, 'The status, node, times and enabled actions shown are from the last read that succeeded.');
});

test('a debug view that failed whole is named, and so are failed sections', () => {
  const whole = attention(input({ debug: null, debugError: 'Internal server error' }));
  assert.deepEqual(whole.map((i) => i.kind), ['debug-unread']);
  assert.doesNotMatch(whole[0].detail ?? '', /placement/);
  const parts = attention(input({ debug: debug({ timeline: failedSection('statement timeout'), ports: failedSection('statement timeout') }) }));
  assert.deepEqual(parts.map((i) => [i.kind, i.title, i.detail, i.target]), [
    ['debug-unread', 'Could not read ports and the timeline', 'statement timeout', 'resources'],
  ]);
});

test('a pending first debug read is not a failure, and a node-only row has no debug view to miss', () => {
  assert.deepEqual(kinds(input({ debug: null, debugError: null })), []);
  for (const kind of ['pool_slot', 'observed_local'] as const) {
    const i = input({ row: nodeOnlyRow(kind), debug: null, debugError: 'sandbox_not_found' });
    assert.deepEqual(kinds(i), []);
    assert.equal(describeState(i).agreement, 'node-only');
  }
});

// ------------------------------------------------------------- order and title

test('the block lists errors, then warnings, then information, in a fixed order within each', () => {
  const items = attention(input({
    row: row({ failure_reason: 'oom', network_policy_status: { conditions: [APPLY_FAILED] } as never }),
    rowError: 'timed out',
    debug: debug({
      quarantine: { quarantined: true, active: ACTIVE_QUARANTINE, history: [] },
      timeline: failedSection('timeout'),
      ports: [{ protocol: 'tcp', guest_port: 80, visibility: 'private', source: 'api', desired_state: 'open', apply_state: 'failed', last_error: 'x', last_observed_at: null }],
    }, { status: 'cleanup_failed' }),
    operations: [
      op('o4', 'restore_sandbox', 'running', '2026-12-16T09:03:00Z'),
      op('o3', 'stop_sandbox', 'canceled', '2026-12-16T09:02:00Z', { completed_at: '2026-12-16T09:02:10Z' }),
      op('o2', 'fork_sandbox', 'expired', '2026-12-16T09:01:00Z', { completed_at: '2026-12-16T09:30:00Z' }),
      op('o1', 'fork_sandbox', 'failed', '2026-12-16T09:00:00Z', { completed_at: '2026-12-16T09:40:00Z' }),
    ],
    operationsError: 'Not Found',
  }));
  assert.deepEqual(items.map((i) => i.kind), [
    'failure', 'quarantine', 'operation-failed',
    'operation-expired', 'cleanup-failed', 'port-error', 'network-policy', 'row-unread', 'debug-unread', 'operations-unread',
    'operation-in-flight', 'operation-canceled',
  ]);
  const rank = { error: 0, warning: 1, info: 2 };
  assert.ok(items.every((item, i) => i === 0 || rank[items[i - 1].level] <= rank[item.level]));
  // The console loop looks for the lifecycle buttons in a card containing
  // "Controls", matched case-insensitively: no line may carry the word.
  assert.ok(items.every((item) => !/controls/i.test(`${item.title} ${item.detail ?? ''}`)));
});

test('the section rule: the debug sections and a pool slot\'s snapshots are not shown for a row the control plane does not hold', () => {
  for (const target of ['timeline', 'quarantine', 'pods', 'resources'] as const) {
    assert.equal(sectionShown(nodeOnlyRow('pool_slot'), target), false);
    assert.equal(sectionShown(nodeOnlyRow('observed_local'), target), false);
    assert.equal(sectionShown(row(), target), true);
  }
  assert.equal(sectionShown(nodeOnlyRow('pool_slot'), 'snapshots'), false);
  assert.equal(sectionShown(nodeOnlyRow('observed_local'), 'snapshots'), true);
  for (const target of ['state', 'operations', 'network-policy'] as const) assert.equal(sectionShown(nodeOnlyRow('pool_slot'), target), true);
});

test('the section-to-tab table: each section a line links to is in the tab that holds it', () => {
  for (const target of ['state', 'operations', 'timeline', 'quarantine', 'pods', 'resources'] as const) assert.equal(sectionTab(target), 'overview');
  assert.equal(sectionTab('snapshots'), 'snapshots');
  assert.equal(sectionTab('network-policy'), 'policy');
  // No line links into the terminal tab.
  const port = { protocol: 'tcp', guest_port: 8080, visibility: 'private', source: 'api', desired_state: 'open', apply_state: 'failed', last_error: 'bind refused', last_observed_at: null };
  const items = attention(input({
    row: row({ failure_reason: 'oom', network_policy_status: { conditions: [APPLY_FAILED] } as never }),
    debug: debug({ snapshots: failedSection('timeout'), ports: [port] }),
  }));
  assert.deepEqual(items.map((i) => i.target && sectionTab(i.target)), ['overview', 'overview', 'policy', 'snapshots']);
});

test('a line links only to a section the page renders, even beside a debug view read before the row changed', () => {
  const port = { protocol: 'tcp', guest_port: 8080, visibility: 'private', source: 'api', desired_state: 'open', apply_state: 'failed', last_error: 'bind refused', last_observed_at: null };
  const nodeOnly = attention(input({ row: nodeOnlyRow('pool_slot'), debug: debug({ pods: failedSection('statement timeout'), ports: [port] }) }));
  assert.deepEqual(nodeOnly.map((i) => [i.kind, i.target]), [['port-error', null], ['debug-unread', null]]);
  const snapshots = (r: SummaryRow) => attention(input({ row: r, debug: debug({ snapshots: failedSection('statement timeout') }) }))[0].target;
  assert.equal(snapshots(nodeOnlyRow('pool_slot')), null);
  assert.equal(snapshots(nodeOnlyRow('observed_local')), 'snapshots');
  assert.equal(snapshots(row()), 'snapshots');
  const withRow = attention(input({ row: row({ failure_reason: 'oom' }), debug: debug({ pods: failedSection('timeout'), ports: [port] }) }));
  assert.deepEqual(withRow.map((i) => [i.kind, i.target]), [['failure', 'timeline'], ['port-error', 'resources'], ['debug-unread', 'pods']]);
});

test('the block is titled by what it holds', () => {
  assert.equal(attentionTitle([{ kind: 'port-error', level: 'warning' }, { kind: 'operation-in-flight', level: 'info' }]), 'Needs attention');
  assert.equal(attentionTitle([{ kind: 'operation-in-flight', level: 'info' }]), 'In progress');
  assert.equal(attentionTitle([{ kind: 'operation-canceled', level: 'info' }]), 'Note');
});

// ------------------------------------------------------------- stored and reported

test('a stored lifecycle and a report that are the same word agree', () => {
  const s = describeState(input());
  assert.deepEqual([s.agreement, s.stored, s.reported, s.reporterIsNode], ['same', 'started', 'started', true]);
  assert.equal(stateSentence(s), "The node's report matches the stored lifecycle.");
});

test('a suspend in flight: stored suspending while the node still reports started; not an attention item', () => {
  const i = input({ debug: withLifecycle('suspending'), operations: [op('o1', 'suspend_sandbox', 'running', '2026-12-16T09:00:00Z')] });
  const s = describeState(i);
  assert.deepEqual([s.agreement, s.stored, s.reported, s.status], ['different', 'suspending', 'started', 'started']);
  assert.equal(stateSentence(s), 'The control plane stores suspending; the node last reported started.');
  assert.deepEqual(s.inFlight, [{ id: 'o1', kind: 'suspend_sandbox', state: 'running', requestedAtMs: Date.parse('2026-12-16T09:00:00Z'), progress: null }]);
  assert.deepEqual(kinds(i), ['operation-in-flight']);
});

test('without a node report, or with a report that has no status, the status shown is the stored lifecycle', () => {
  const noReport = describeState(input({ row: row(SUSPENDED_ROW), debug: withLifecycle('suspended', {}, null) }));
  assert.deepEqual([noReport.agreement, noReport.status, noReport.stored, noReport.reportedBy], ['no-report', 'suspended', 'suspended', null]);
  assert.equal(stateSentence(noReport), 'No node reports a status for this sandbox, so its status is the stored lifecycle.');
  const noStatus = describeState(input({ row: row(SUSPENDED_ROW), debug: withLifecycle('suspended', {}, { status: null }) }));
  assert.equal(noStatus.agreement, 'no-report');
  assert.equal(noStatus.status, noStatus.stored);
  assert.notEqual(noStatus.reportedBy, null);
});

test('the state sentence when the stored lifecycle or the report is not known, and for a node-only row', () => {
  assert.match(stateSentence(describeState(input({ debug: null, debugError: 'Not Found' }))), /without the debug view the page cannot tell which/);
  assert.match(stateSentence(describeState(input({ debug: debug({ resources: failedSection('timeout') }) }))), /^The node's report could not be read/);
  assert.match(stateSentence(describeState(input({ row: nodeOnlyRow('pool_slot'), debug: null, debugError: 'sandbox_not_found' }))), /has no row for it, so it has no stored lifecycle/);
});

// ------------------------------------------------------------- the node

test("the sandbox's node is the row's: a debug view still placing it elsewhere does not move it", () => {
  const s = describeState(input({
    row: row({ active_node_id: OTHER_NODE, active_node: { id: OTHER_NODE, name: 'ip-10-0-1-23.example.internal', role: 'worker', address: '10.0.1.23', managed_by: 'k8s' } }),
  }));
  assert.deepEqual(s.node, { id: OTHER_NODE, label: 'ip-10-0-1-23.example.internal', role: 'worker', address: '10.0.1.23', k8sNodeName: null });
  assert.equal(s.reporterIsNode, false);
});

test('a row that names no node has no node, though an older debug view still places it on one', () => {
  const s = describeState(input({ row: row(SUSPENDED_ROW) }));
  assert.equal(s.node, null);
  assert.equal(s.reporterIsNode, false);
  assert.deepEqual(s.reportedBy, { nodeId: NODE, k8sNodeName: 'ip-10-0-1-17.example.internal', address: null });
});

const OTHER_TARGET = { target_node_id: OTHER_NODE, target_node_address: '10.0.1.23', target_node_role: 'worker', target_k8s_node_name: 'ip-10-0-1-23.example.internal' };
const OTHER_TARGET_NODE = { id: OTHER_NODE, label: 'ip-10-0-1-23.example.internal', role: 'worker' };

test('a placed sandbox has its node as its target, which is not shown', () => {
  assert.equal(describeState(input()).targetNode, null);
});

test('a row that names no node beside an older debug view placing the sandbox on its target: no node and no target', () => {
  const s = describeState(input({ row: row(SUSPENDED_ROW) }));
  assert.equal(s.node, null);
  assert.equal(s.targetNode, null);
});

test('a placement with a target and no active node shows the target', () => {
  const restoring = describeState(input({
    row: row({ ...SUSPENDED_ROW, status: 'restoring', lifecycle: 'restoring' }),
    debug: withLifecycle('restoring', { placement: { ...UNPLACED, ...OTHER_TARGET } }),
  }));
  assert.deepEqual(restoring.targetNode, OTHER_TARGET_NODE);
  // A suspended read keeps the node it left as the target.
  const suspended = describeState(input({ row: row(SUSPENDED_ROW), debug: withLifecycle('suspended', {}, null) }));
  assert.deepEqual(suspended.targetNode, { id: NODE, label: 'ip-10-0-1-17.example.internal', role: 'worker' });
});

test('a placement whose target is not its active node shows the target', () => {
  const s = describeState(input({ debug: debug({ placement: { ...(debug().placement as object), ...OTHER_TARGET } }) }));
  assert.deepEqual(s.targetNode, OTHER_TARGET_NODE);
});

test('a row that already names the target does not show it again', () => {
  const s = describeState(input({
    row: row({ active_node_id: OTHER_NODE, active_node: { id: OTHER_NODE, name: 'ip-10-0-1-23.example.internal', role: 'worker', address: '10.0.1.23', managed_by: 'k8s' } }),
    debug: debug({ placement: { ...(debug().placement as object), ...OTHER_TARGET } }),
  }));
  assert.equal(s.node?.id, OTHER_NODE);
  assert.equal(s.targetNode, null);
});

test("the report names its node's address when the server sends it", () => {
  assert.deepEqual(describeState(input({ debug: debug({}, { node_address: '10.0.1.17' }) })).reportedBy, { nodeId: NODE, k8sNodeName: 'ip-10-0-1-17.example.internal', address: '10.0.1.17' });
  assert.deepEqual(describeState(input()).reportedBy, { nodeId: NODE, k8sNodeName: 'ip-10-0-1-17.example.internal', address: null });
});

// ------------------------------------------------------------- auto lifecycle

test('the next automatic event comes from the debug view while the stored lifecycle is started or paused', () => {
  assert.equal(describeState(input()).nextAutoEventAtMs, 1_797_000_000_000);
  assert.equal(describeState(input({ debug: withLifecycle('paused') })).nextAutoEventAtMs, 1_797_000_000_000);
  assert.equal(describeState(input({ row: row(SUSPENDED_ROW), debug: withLifecycle('suspended', {}, null) })).nextAutoEventAtMs, null);
  assert.equal(describeState(input({ debug: debug({ resources: failedSection('timeout') }) })).nextAutoEventAtMs, null);
  assert.equal(describeState(input({ debug: null, debugError: 'Not Found' })).nextAutoEventAtMs, null);
});

const policyOf = (auto_lifecycle: SummaryRow['auto_lifecycle']) => describeState(input({ row: row({ auto_lifecycle }) })).policy;

test("a policy reads as each condition set's stages, then the wake sources", () => {
  assert.equal(policyOf({
    wake: { on: ['access'] },
    condition_sets: { access_idle: { kind: 'inactivity', activity_source: 'access' } },
    stages: [{ condition_set: 'access_idle', at: '15m', action: 'pause' }, { condition_set: 'access_idle', at: '2h', action: 'suspend' }],
  }), 'pause after 15m, then suspend after 2h without access; wakes on access');
});

test('condition sets are timed apart, so a later set that comes due first is not chained after the first', () => {
  assert.equal(policyOf({
    condition_sets: { access_idle: { kind: 'inactivity', activity_source: 'access' }, command_idle: { kind: 'inactivity', activity_source: 'command' } },
    stages: [{ condition_set: 'access_idle', at: '2h', action: 'suspend' }, { condition_set: 'command_idle', at: '5m', action: 'pause' }],
  }), 'suspend after 2h without access; pause after 5m without a command');
});

test('off only when the server would call the policy disabled; stages without an action say so', () => {
  assert.equal(policyOf({ wake: { on: [] }, condition_sets: {}, stages: [] }), 'off');
  assert.equal(policyOf({ condition_sets: { access_idle: { kind: 'inactivity', activity_source: 'access' } }, stages: [] }), 'no stages');
  assert.equal(policyOf({
    condition_sets: { access_idle: { kind: 'inactivity', activity_source: 'access' } },
    stages: [{ condition_set: 'access_idle', at: '30m', action: 'none' }],
  }), 'no action after 30m without access');
});

test('a policy with wake sources and no stages, and the guest-activity wording', () => {
  assert.equal(policyOf({ wake: { on: ['access', 'command'] }, condition_sets: {}, stages: [] }), 'wakes on access or command');
  assert.equal(policyOf({
    condition_sets: { guest_activity: { kind: 'guest_activity' } },
    stages: [{ condition_set: 'guest_activity', at: '1h', action: 'suspend' }],
  }), 'suspend after 1h of guest inactivity');
});

test('a row without a policy, or a node-only row, shows no policy', () => {
  assert.equal(policyOf(null), null);
  assert.equal(policyOf(undefined), null);
  assert.equal(describeState(input({ row: nodeOnlyRow('observed_local'), debug: null, debugError: 'sandbox_not_found' })).policy, null);
});

// ------------------------------------------------------------- older server and activity

test('a row from an older server, without the newer fields, yields no guesses', () => {
  const old: SummaryRow = { id: SANDBOX, status: 'started' };
  const i = input({ row: old, debug: null, debugError: 'Not Found' });
  const s = describeState(i);
  assert.deepEqual([s.placement, s.node, s.policy, s.nextAutoEventAtMs], [null, null, null, null]);
  assert.deepEqual(activityTimes(old), []);
  assert.deepEqual(kinds(i), ['debug-unread']);
});

test('activity times are the row times in a fixed order; a field left out is not shown, a null one reads as none recorded', () => {
  const r = row({ last_access_at: null });
  delete r.last_command_at;
  assert.deepEqual(activityTimes(r).map((t) => [t.label, t.atMs === null]), [['Created', false], ['Last used', false], ['Last access', true]]);
  assert.deepEqual(activityTimes(row({ created_at: null })).map((t) => t.key), ['last_used_at', 'last_access_at', 'last_command_at']);
});

test('a pool slot or observed-only sandbox shows only when it was created', () => {
  assert.deepEqual(activityTimes(nodeOnlyRow('pool_slot')).map((t) => t.key), ['created_at']);
  assert.deepEqual(activityTimes(nodeOnlyRow('observed_local')).map((t) => t.key), ['created_at']);
});

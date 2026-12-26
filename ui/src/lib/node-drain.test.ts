import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  AUDIT_EVENT_MAX_LIMIT,
  NODE_ACTIONS,
  confirmationPhrase,
  DrainCandidatesPollPacer,
  HOLD_GROUPS,
  drainElapsedMs,
  drainHistory,
  drainStage,
  fetchBoundedDrainCandidates,
  formatDuration,
  groupHolds,
  holdGatesLabel,
  holdGroup,
  holdSandboxFilter,
  holdSentence,
  heartbeat,
  historyMayBeTruncated,
  kubeNodePresence,
  liveness,
  NodesReadTracker,
  STALE_CRITICAL_MS,
  STALE_SERIOUS_MS,
  terminateRefusal,
  typedConfirmationMatches,
  unlistedReasons,
  verifyDrainBeforeConfirm,
} from './node-drain.ts';
import { withTimeout } from './serial-reads.ts';

const NODE = '0b4f5c1e-7d2a-4c9b-9f31-2a6e8d0c5b17';
const OTHER = '6c1d2e3f-4a5b-4c6d-8e7f-9a0b1c2d3e4f';

test('the phrase is the node name, or its ID without one', () => {
  assert.equal(confirmationPhrase({ id: NODE, name: 'worker-a' }), 'worker-a');
  assert.equal(confirmationPhrase({ id: NODE, name: null }), NODE);
  assert.equal(confirmationPhrase({ id: NODE, name: '  ' }), NODE);
});

test('only the exact phrase confirms', () => {
  assert.ok(typedConfirmationMatches('worker-a', 'worker-a'));
  assert.ok(typedConfirmationMatches('  worker-a ', 'worker-a'));
  for (const typed of ['', 'worker', 'Worker-a', 'worker-a2', 'worker-b']) {
    assert.ok(!typedConfirmationMatches(typed, 'worker-a'), typed);
  }
  assert.ok(!typedConfirmationMatches('', ''));
});

const refusal = (status: number, body: Record<string, unknown> | null) => Object.assign(new Error('refused'), { status, body });

test('an occupancy refusal lists each kind of sandbox it counted', () => {
  const both = terminateRefusal(refusal(409, { error: 'x', sandboxes_active: 2, sandboxes_drain_blockers: 1, sandboxes_local_snapshots: 1 }));
  assert.ok(both);
  assert.equal(both.title, 'Terminate refused: the node still holds sandboxes');
  assert.equal(both.reasons.length, 2);
  assert.match(both.reasons[0], /^2 sandboxes still occupy this node; terminating would destroy them\.$/);
  assert.match(both.reasons[1], /^1 sandbox is held for this node: /);
  assert.deepEqual(both.counts, { active: 2, blockers: 1 });

  const active = terminateRefusal(refusal(409, { sandboxes_active: 1, sandboxes_drain_blockers: 0 }));
  assert.ok(active);
  assert.deepEqual(active.reasons, ['1 sandbox still occupies this node; terminating would destroy it.']);
  assert.deepEqual(active.counts, { active: 1, blockers: 0 });

  const blockers = terminateRefusal(refusal(409, { sandboxes_active: 0, sandboxes_drain_blockers: 3 }));
  assert.ok(blockers);
  assert.equal(blockers.reasons.length, 1);
  assert.match(blockers.reasons[0], /^3 sandboxes are held for this node/);
  // A count the body leaves out is zero.
  assert.deepEqual(terminateRefusal(refusal(409, { sandboxes_drain_blockers: 3 }))?.counts, { active: 0, blockers: 3 });
});

test('an occupancy refusal from a release with only the alias still counts the blockers', () => {
  const alias = terminateRefusal(refusal(409, { sandboxes_active: 0, sandboxes_local_snapshots: 4 }));
  assert.ok(alias);
  assert.match(alias.reasons[0], /^4 sandboxes are held/);
  assert.deepEqual(alias.counts, { active: 0, blockers: 4 });
  // The real key wins over the alias when both are present.
  const both = terminateRefusal(refusal(409, { sandboxes_active: 0, sandboxes_drain_blockers: 2, sandboxes_local_snapshots: 9 }));
  assert.ok(both);
  assert.match(both.reasons[0], /^2 sandboxes are held/);
  assert.deepEqual(both.counts, { active: 0, blockers: 2 });
});

test('an occupancy refusal with zero counts still says something', () => {
  const zero = terminateRefusal(refusal(409, { sandboxes_active: 0, sandboxes_drain_blockers: 0 }));
  assert.ok(zero);
  assert.equal(zero.reasons.length, 1);
  assert.deepEqual(zero.counts, { active: 0, blockers: 0 });
});

test('a phase refusal names the phase and where terminate is accepted from', () => {
  assert.deepEqual(terminateRefusal(refusal(409, { error: 'drain-phase transition not allowed', current_drain_phase: 'draining', allowed_from: ['drained'] })), {
    title: 'Terminate refused: the node is not drained',
    reasons: ['The node is draining.', 'Terminate is accepted only from: drained.'],
  });
  assert.deepEqual(terminateRefusal(refusal(409, { current_drain_phase: null, allowed_from: ['drained'] }))?.reasons[0], 'The node is not draining.');
});

test('other answers are not read as a terminate refusal', () => {
  assert.equal(terminateRefusal(refusal(409, { error: 'something else' })), null);
  assert.equal(terminateRefusal(refusal(501, { sandboxes_active: 1 })), null);
  assert.equal(terminateRefusal(refusal(500, { current_drain_phase: 'draining' })), null);
  assert.equal(terminateRefusal(refusal(409, null)), null);
  assert.equal(terminateRefusal(null), null);
  assert.equal(terminateRefusal(new Error('network')), null);
});

const NOW = Date.parse('2026-01-01T12:00:00Z');
type NodeStatus = NonNullable<Parameters<typeof heartbeat>[0]['status']>;
const status = (observed: string, staleAfter: string) => ({ observed_at: observed, stale_after: staleAfter, stale: false }) as unknown as NodeStatus;

test('a heartbeat is fresh until stale_after and stale from it, whatever the snapshot flag said', () => {
  const window = status('2026-01-01T11:59:00Z', '2026-01-01T12:01:30Z');
  assert.deepEqual(heartbeat({ last_heartbeat: '2026-01-01T11:59:00Z', status: window }, NOW), { state: 'fresh', ageMs: 60_000, windowMs: 150_000 });
  const atEdge = status('2026-01-01T11:57:30Z', '2026-01-01T12:00:00Z');
  assert.equal(heartbeat({ last_heartbeat: '2026-01-01T11:57:30Z', status: atEdge }, NOW).state, 'stale');
  const flaggedStale = { ...status('2026-01-01T11:59:00Z', '2026-01-01T12:05:00Z'), stale: true };
  assert.equal(heartbeat({ last_heartbeat: '2026-01-01T11:59:00Z', status: flaggedStale }, NOW).state, 'fresh');
  const flaggedFresh = status('2026-01-01T11:50:00Z', '2026-01-01T11:55:00Z');
  assert.equal(heartbeat({ last_heartbeat: '2026-01-01T11:50:00Z', status: flaggedFresh }, NOW).state, 'stale');
});

test('a node without a status snapshot has no heartbeat evidence', () => {
  assert.deepEqual(heartbeat({ last_heartbeat: null, status: null }, NOW), { state: 'no-status', ageMs: null, windowMs: null });
  assert.deepEqual(heartbeat({ last_heartbeat: '2026-01-01T11:59:30Z', status: null }, NOW), { state: 'no-status', ageMs: 30_000, windowMs: null });
});

test('the heartbeat age runs from the newer of observed_at and last_heartbeat', () => {
  const recent = status('2026-01-01T11:59:40Z', '2026-01-01T12:02:10Z');
  const beat = heartbeat({ last_heartbeat: '2025-12-29T12:00:00Z', status: recent }, NOW);
  assert.equal(beat.ageMs, 20_000);
  assert.equal(beat.state, 'fresh');
});

test('an unreachable status does not count as a heartbeat', () => {
  const failed = { ...status('2026-01-01T11:59:55Z', '2026-01-01T12:02:10Z'), reachable: false };
  const beat = heartbeat({ last_heartbeat: '2026-01-01T11:50:00Z', status: failed }, NOW);
  assert.equal(beat.ageMs, 600_000);
  assert.equal(heartbeat({ last_heartbeat: null, status: failed }, NOW).ageMs, null);
});

const iso = (atMs: number) => new Date(atMs).toISOString();
const DAY = 24 * 60 * 60_000;
// The admin API's status block for an observation `agoMs` before NOW, stale
// `staleInMs` from NOW (negative: in the past). `stale` is the API's flag,
// by its own clock; it agrees with the browser's unless given.
const observation = (agoMs: number, staleInMs: number, reachable = true, stale = staleInMs <= 0) => ({
  ...status(iso(NOW - agoMs), iso(NOW + staleInMs)),
  stale,
  reachable,
});
// The API sends `nodes.last_heartbeat`, or the snapshot's `observed_at` when
// that is null. A Kubernetes node's row carries the observation's time; a
// Direct node's carries only its registration's stamp.
const k8sNode = (agoMs: number, staleInMs: number, reachable?: boolean, stale?: boolean) => ({ last_heartbeat: iso(NOW - agoMs), status: observation(agoMs, staleInMs, reachable, stale) });
const directNode = (agoMs: number, staleInMs: number, reachable?: boolean, stale?: boolean) => ({ last_heartbeat: iso(NOW - 3 * DAY), status: observation(agoMs, staleInMs, reachable, stale) });

test('a node is live while its reachable snapshot is fresh by both the status stale flag and stale_after, and stale otherwise, silent since observed_at', () => {
  for (const make of [k8sNode, directNode]) {
    assert.deepEqual(liveness(make(60_000, 1), NOW), { state: 'live', observedAtMs: NOW - 60_000 });
    // Silent since the observation that answered, not the registration days earlier.
    assert.deepEqual(liveness(make(60_000, 0), NOW), { state: 'stale', level: 'minor', heardAtMs: NOW - 60_000, silentMs: 60_000 });
    // The API's clock is ahead of the browser's: it marked the snapshot
    // stale while its stale_after is still ahead by the browser's.
    assert.deepEqual(liveness(make(60_000, 30_000, true, true), NOW), { state: 'stale', level: 'minor', heardAtMs: NOW - 60_000, silentMs: 60_000 });
    // A response the API sent fresh expires in the browser at stale_after.
    assert.deepEqual(liveness(make(60_000, -1, true, false), NOW), { state: 'stale', level: 'minor', heardAtMs: NOW - 60_000, silentMs: 60_000 });
  }
  // A stale_after far in the future (a long window, or a clock ahead) is the
  // API's word that the node is fresh, even after an hour of silence.
  assert.deepEqual(liveness(k8sNode(2 * STALE_CRITICAL_MS, 24 * STALE_CRITICAL_MS), NOW), { state: 'live', observedAtMs: NOW - 2 * STALE_CRITICAL_MS });
});

test('a failed observation reads unreachable for at least the time since it, whatever its stale_after', () => {
  // The create-failure write: reachable false, stale_after ahead.
  assert.deepEqual(liveness(k8sNode(120_000, 60_000, false), NOW), { state: 'unreachable', level: 'minor', sinceMs: NOW - 120_000, atLeastMs: 120_000 });
  // On Direct the row's last_heartbeat is the registration, days old.
  assert.deepEqual(liveness(directNode(120_000, 60_000, false), NOW), { state: 'unreachable', level: 'minor', sinceMs: NOW - 120_000, atLeastMs: 120_000 });
  // No longer fresh either: still unreachable, not stale.
  assert.deepEqual(liveness(k8sNode(STALE_CRITICAL_MS, -1, false), NOW), { state: 'unreachable', level: 'critical', sinceMs: NOW - STALE_CRITICAL_MS, atLeastMs: STALE_CRITICAL_MS });
});

test('stale and unreachable grow more prominent at 15 minutes and at 1 hour of silence', () => {
  assert.equal(STALE_SERIOUS_MS, 15 * 60_000);
  assert.equal(STALE_CRITICAL_MS, 60 * 60_000);
  const cases: Array<[number, string]> = [
    [STALE_SERIOUS_MS - 1, 'minor'],
    [STALE_SERIOUS_MS, 'serious'],
    [STALE_SERIOUS_MS + 1, 'serious'],
    [STALE_CRITICAL_MS - 1, 'serious'],
    [STALE_CRITICAL_MS, 'critical'],
    [10 * STALE_CRITICAL_MS, 'critical'],
  ];
  for (const [silentMs, level] of cases) {
    const stale = liveness(k8sNode(silentMs, -1), NOW);
    assert.equal(stale.state, 'stale', `${silentMs}`);
    assert.equal(stale.level, level, `${silentMs}`);
    assert.equal(stale.silentMs, silentMs);
    const unreachable = liveness(k8sNode(silentMs, 60_000, false), NOW);
    assert.equal(unreachable.state, 'unreachable', `${silentMs}`);
    assert.equal(unreachable.level, level, `${silentMs}`);
  }
});

test('without a snapshot a node is stale since last_heartbeat, or never reported without one', () => {
  assert.deepEqual(liveness({ last_heartbeat: iso(NOW - 30_000), status: null }, NOW), { state: 'stale', level: 'minor', heardAtMs: NOW - 30_000, silentMs: 30_000 });
  assert.deepEqual(liveness({ last_heartbeat: null, status: null }, NOW), { state: 'never' });
});

test('durations read in the two largest units', () => {
  assert.equal(formatDuration(0), '0s');
  assert.equal(formatDuration(45_900), '45s');
  assert.equal(formatDuration(192_000), '3m 12s');
  assert.equal(formatDuration(7_500_000), '2h 5m');
  assert.equal(formatDuration(273_600_000), '3d 4h');
  assert.equal(formatDuration(-5), '0s');
});

test('drain elapsed time runs from drain_started_at', () => {
  assert.equal(drainElapsedMs({ drain_started_at: '2026-01-01T11:55:00Z' }, NOW), 300_000);
  assert.equal(drainElapsedMs({ drain_started_at: null }, NOW), null);
});

test('Kubernetes presence distinguishes a missing Node from an unknown cache and falls back to cordon on older APIs', () => {
  assert.equal(kubeNodePresence({ k8s_node_name: 'kind-worker', k8s_node_present: true }), 'present');
  assert.equal(kubeNodePresence({ k8s_node_name: 'kind-worker', k8s_node_present: false }), 'absent');
  assert.equal(kubeNodePresence({ k8s_node_name: 'kind-worker', cordoned: false }), 'present');
  assert.equal(kubeNodePresence({ k8s_node_name: 'kind-worker', cordoned: true }), 'present');
  assert.equal(kubeNodePresence({ k8s_node_name: 'kind-worker' }), 'unknown');
  assert.equal(kubeNodePresence({ k8s_node_name: null, cordoned: false }), 'none');
});

const event = (path: string, at: string, extra: Record<string, unknown> = {}) => ({
  id: `${path}-${at}`, actor_email: 'operator@example.test' as string | null, actor_user_id: 'u1', method: 'POST',
  path, status_code: 200, success: true, created_at: at, ...extra,
});

test("the history keeps this node's actions, newest first", () => {
  const events = [
    event(`/nodes/${NODE}:drain`, '2026-01-01T10:00:00Z'),
    event(`/admin/api/v1/nodes/${NODE}:undrain`, '2026-01-01T11:00:00Z', { actor_email: null }),
    event(`/nodes/${NODE}:terminate`, '2026-01-01T10:30:00Z', { status_code: 409, success: false }),
    event(`/nodes/${OTHER}:drain`, '2026-01-01T10:45:00Z'),
    event(`/nodes/${NODE}`, '2026-01-01T10:50:00Z', { method: 'PATCH' }),
    event(`/nodes/${NODE}/network-policy:reconcile`, '2026-01-01T10:55:00Z'),
    event(`/node-groups/${NODE}:drain`, '2026-01-01T10:56:00Z'),
    event(`/nodes/${NODE}:drain`, '2026-01-01T10:57:00Z', { method: 'GET' }),
    event(`/nodes/${NODE}:unknown`, '2026-01-01T10:58:00Z'),
  ];
  const history = drainHistory(events, NODE);
  assert.deepEqual(history.map((e) => [e.action, e.at, e.statusCode, e.success, e.actor]), [
    ['undrain', '2026-01-01T11:00:00Z', 200, true, 'u1'],
    ['terminate', '2026-01-01T10:30:00Z', 409, false, 'operator@example.test'],
    ['drain', '2026-01-01T10:00:00Z', 200, true, 'operator@example.test'],
  ]);
});

test('every node action is part of the history', () => {
  const actions = ['drain', 'undrain', 'terminate', 'cordon', 'uncordon', 'force-upload-local-snapshots'];
  assert.deepEqual([...NODE_ACTIONS].sort(), [...actions].sort());
  const events = actions.map((action, i) => event(`/nodes/${NODE}:${action}`, `2026-01-01T10:0${i}:00Z`));
  assert.deepEqual(drainHistory(events, NODE).map((e) => e.action), [...actions].reverse());
});

test('a full page of audit events may hide older history', () => {
  assert.ok(historyMayBeTruncated(AUDIT_EVENT_MAX_LIMIT, AUDIT_EVENT_MAX_LIMIT));
  assert.ok(!historyMayBeTruncated(AUDIT_EVENT_MAX_LIMIT - 1, AUDIT_EVENT_MAX_LIMIT));
  assert.ok(!historyMayBeTruncated(0, AUDIT_EVENT_MAX_LIMIT));
});

// ------------------------------------------------------------- holds

type HoldRow = Parameters<typeof holdSentence>[0];
type DrainStageType = Parameters<typeof holdGroup>[1];
const REASONS = ['volume_bound', 'census_absent', 'evacuating', 'upload_in_flight', 'stuck_transient', 'transient', 'local_only_snapshot', 'resident', 'termination_blocking'] as const;
const hold = (reason: string, overrides: Record<string, unknown> = {}): HoldRow => ({
  sandbox_id: `${reason}-id`,
  lifecycle: 'started',
  lifecycle_changed_at: '2026-01-01T11:45:00Z',
  placement: 'active',
  reason,
  counted_by: { terminate: true, drain: true, drain_with_termination_blocking_gate: true },
  terms: { resident: true, drain_blocker: false, active_resident: true },
  facts: {
    volume_on_node: false, census_absent: false, durable_snapshot: false, upload_in_flight: false, upload_started_at: null,
    evacuation_restore_target: null, restore_attempt_count: null, next_restore_attempt_at: null, past_stuck_threshold: true,
  },
  ...overrides,
} as HoldRow);

const STAGES: DrainStageType[] = ['none', 'gentle', 'forced', 'parked'];
const NOT_COUNTED = { terminate: false, drain: false, drain_with_termination_blocking_gate: false };

// The drain acts on the node's sandboxes, as its mode says, only while the
// node is draining; a drained or terminating node is parked.
test('every reason has a group under every drain stage', () => {
  const N = 'needs_you', H = 'handled_automatically', W = 'waiting_on_users', B = 'blocks_terminate';
  const expected = {
    volume_bound: [N, N, N, N],
    census_absent: [N, N, N, N],
    evacuating: [H, H, H, H],
    upload_in_flight: [H, H, H, H],
    stuck_transient: [N, N, H, N],
    transient: [H, H, H, H],
    local_only_snapshot: [H, H, H, N],
    resident: [W, W, H, N],
    termination_blocking: [B, B, B, B],
  };
  assert.deepEqual(Object.keys(expected).sort(), [...REASONS].sort());
  for (const reason of REASONS) {
    assert.deepEqual(STAGES.map((stage) => holdGroup(hold(reason), stage)), expected[reason], reason);
  }
  // An evacuation stopped part-way waits for a forced drain; one restoring
  // onto this node is the evacuation's own.
  assert.deepEqual(STAGES.map((stage) => holdGroup(hold('evacuating', { lifecycle: 'stopped' }), stage)), [B, B, H, B]);
  assert.deepEqual(STAGES.map((stage) => holdGroup(hold('evacuating', { lifecycle: 'restoring' }), stage)), [H, H, H, H]);
  // A row no gate counts is only listed, whatever its reason and stage.
  for (const reason of REASONS) {
    assert.deepEqual(STAGES.map((stage) => holdGroup(hold(reason, { counted_by: NOT_COUNTED }), stage)), Array(4).fill('not_counted'), reason);
  }
  // One flag is enough to count it: a census-absent row the drain counts
  // still needs someone.
  const drainOnly = { terminate: false, drain: true, drain_with_termination_blocking_gate: false };
  assert.deepEqual(STAGES.map((stage) => holdGroup(hold('census_absent', { counted_by: drainOnly }), stage)), [N, N, N, N]);
});

test('the drain stage reads a missing mode as gentle and a finished drain as parked', () => {
  assert.equal(drainStage({ drain_phase: null, drain_mode: 'forced' }), 'none');
  assert.equal(drainStage({ drain_phase: 'draining', drain_mode: null }), 'gentle');
  assert.equal(drainStage({ drain_phase: 'draining', drain_mode: 'forced' }), 'forced');
  assert.equal(drainStage({ drain_phase: 'drained', drain_mode: 'forced' }), 'parked');
  assert.equal(drainStage({ drain_phase: 'terminating', drain_mode: 'gentle' }), 'parked');
});

test('groups come in panel order, skip empty ones and keep the API row order', () => {
  const rows = [
    hold('resident', { sandbox_id: 'r1' }), hold('census_absent'), hold('termination_blocking'), hold('resident', { sandbox_id: 'r2' }),
    hold('census_absent', { sandbox_id: 'listed', counted_by: NOT_COUNTED }),
  ];
  const gentle = groupHolds(rows, 'gentle', NOW);
  assert.deepEqual(gentle.map((g) => g.key), ['needs_you', 'waiting_on_users', 'blocks_terminate', 'not_counted']);
  assert.deepEqual(gentle[1].rows.map((r) => r.sandbox_id), ['r1', 'r2']);
  assert.deepEqual(gentle[3].rows.map((r) => r.sandbox_id), ['listed']);
  assert.deepEqual(gentle.map((g) => g.title), ['Needs you', 'Waiting on users', 'Blocks terminate', 'Listed, not counted']);
  assert.deepEqual(groupHolds(rows, 'forced', NOW).map((g) => g.key), ['needs_you', 'handled_automatically', 'blocks_terminate', 'not_counted']);
  assert.deepEqual(HOLD_GROUPS.map((g) => g.key), ['needs_you', 'handled_automatically', 'waiting_on_users', 'blocks_terminate', 'not_counted']);
  assert.deepEqual(HOLD_GROUPS.map((g) => g.title), ['Needs you', 'Handled automatically', 'Waiting on users', 'Blocks terminate', 'Listed, not counted']);
  assert.deepEqual(groupHolds([], 'none', NOW), []);
});

test('only needs-you opens; each kind keeps its rows, full age range and distinct gates', () => {
  const snapshots = Array.from({ length: 163 }, (_, i) => hold('local_only_snapshot', {
    sandbox_id: `snapshot-${i}`, lifecycle_changed_at: iso(NOW - (i + 1) * 60_000),
  }));
  const residents = Array.from({ length: 32 }, (_, i) => hold('resident', { sandbox_id: `resident-${i}` }));
  const groups = groupHolds([
    ...snapshots, ...residents,
    hold('upload_in_flight', { lifecycle_changed_at: 'unknown' }),
    hold('stuck_transient'),
    hold('stuck_transient', { sandbox_id: 'drain-only', counted_by: { ...NOT_COUNTED, drain: true }, lifecycle_changed_at: 'unknown' }),
    hold('termination_blocking'), hold('resident', { counted_by: NOT_COUNTED }),
  ], 'gentle', NOW);
  assert.deepEqual(groups.map((g) => [g.key, g.open, g.kinds.map((k) => [k.reason, k.rows.length])]), [
    ['needs_you', true, [['stuck_transient', 2]]],
    ['handled_automatically', false, [['local_only_snapshot', 163], ['upload_in_flight', 1]]],
    ['waiting_on_users', false, [['resident', 32]]],
    ['blocks_terminate', false, [['termination_blocking', 1]]],
    ['not_counted', false, [['resident', 1]]],
  ]);
  assert.deepEqual(groups[1].kinds[0].rows, snapshots);
  assert.equal(groups[1].kinds[0].age, '1m 0s – 2h 43m');
  assert.equal(groups[1].kinds[1].age, 'unknown');
  assert.equal(groups[2].kinds[0].age, '15m 0s');
  assert.equal(groups[2].kinds[0].gates, 'drain and terminate');
  assert.equal(groups[0].kinds[0].gates, '1 drain and terminate · 1 drain');
  assert.equal(groups[0].kinds[0].age, '15m 0s · some unknown');
  assert.match(groups[0].kinds[0].explanation, /longer than the stuck threshold/);
  assert.match(groups[1].kinds[0].explanation, /no durable snapshot/);
  assert.equal(groups[4].kinds[0].gates, 'neither');
  assert.equal(groups[4].kinds[0].explanation, 'Neither gate counts these rows; they are listed for context.');
});

test('a newer hold reason remains visible for inspection without assuming a remedy', () => {
  const unknown = hold('new_reason');
  const [group] = groupHolds([unknown], 'none', NOW);
  assert.ok(group, 'the unknown reason must still have a group');
  assert.equal(group.key, 'needs_you');
  assert.equal(group.kinds[0].explanation, 'Unrecognized reason. Inspect the rows before acting.');
  assert.match(holdSentence(unknown, NOW, 600, 'none', null), /new_reason/);
});

// A hold for a bound volume is a kind of its own: without its entry the panel
// calls it an unrecognized reason. Its sentence names Undrain only where the
// API takes it.
test('a bound volume has its own explanation and offers Undrain only before terminating', () => {
  const row = hold('volume_bound', { lifecycle: 'suspended', placement: 'volume', facts: { ...hold('x').facts, volume_on_node: true } });
  const [group] = groupHolds([row], 'gentle', NOW);
  assert.ok(group, 'the hold must have a group');
  assert.equal(group.key, 'needs_you');
  assert.match(group.kinds[0].explanation, /^These sandboxes have a bound volume whose data is on this node/);
  assert.match(holdSentence(row, NOW, 600, 'none', null), /A drain of this node would not finish until the sandbox is deleted\.$/);
  assert.match(holdSentence(row, NOW, 600, 'parked', 'drained'), /cannot be terminated until the sandbox is deleted; Undrain returns the node to service\.$/);
  assert.match(holdSentence(row, NOW, 600, 'parked', 'terminating'), /cannot be terminated until the sandbox is deleted\.$/);
});

// A hold has one reason. A `volume_bound` row can be a suspended sandbox whose
// only snapshot is on the same node. The upload lists that sandbox, so its
// group offers the upload and its sentence says what the upload leaves.
test('a suspended sandbox pinned here with a bound volume and no durable snapshot still offers the upload', () => {
  const facts = { ...hold('x').facts, volume_on_node: true };
  const listed: [string, HoldRow][] = [
    ['target only', hold('volume_bound', { lifecycle: 'suspended', placement: 'target', facts })],
    ['active and target', hold('volume_bound', { lifecycle: 'suspended', placement: 'both', facts })],
  ];
  const notListed: [string, HoldRow][] = [
    ['durable', hold('volume_bound', { lifecycle: 'suspended', placement: 'target', facts: { ...facts, durable_snapshot: true } })],
    ['uploading', hold('volume_bound', { lifecycle: 'suspended', placement: 'target', facts: { ...facts, upload_in_flight: true } })],
    ['pinned elsewhere', hold('volume_bound', { lifecycle: 'suspended', placement: 'volume', facts })],
    ['active only', hold('volume_bound', { lifecycle: 'suspended', placement: 'active', facts })],
    ['started', hold('volume_bound', { placement: 'both', facts })],
  ];
  const clause = / It is also suspended with its only snapshot on this node's disk; uploading the snapshot does not release the node\.$/;
  for (const stage of STAGES) {
    const phase = stage === 'parked' ? 'drained' : null;
    for (const [name, row] of listed) {
      assert.equal(groupHolds([row], stage, NOW)[0].offersUpload, true, `${name}, ${stage}`);
      assert.match(holdSentence(row, NOW, 600, stage, phase), clause, `${name}, ${stage}`);
    }
    for (const [name, row] of notListed) {
      assert.equal(groupHolds([row], stage, NOW)[0].offersUpload, false, `${name}, ${stage}`);
      assert.doesNotMatch(holdSentence(row, NOW, 600, stage, phase), /snapshot/, `${name}, ${stage}`);
    }
    assert.equal(groupHolds([hold('local_only_snapshot', { lifecycle: 'suspended', placement: 'target' })], stage, NOW)[0].offersUpload, true, stage);
  }
});

// The upload lists a sandbox by its lifecycle, placement and snapshot, not by
// the one reason the hold shows.
test('a hold of another reason offers the upload when the upload lists its sandbox', () => {
  const facts = { ...hold('x').facts, evacuation_restore_target: 'started' };
  for (const stage of STAGES) {
    const offers = (over: Partial<HoldRow>) =>
      groupHolds([hold('evacuating', { lifecycle: 'suspended', placement: 'target', facts, ...over })], stage, NOW)[0].offersUpload;
    assert.equal(offers({}), true, stage);
    assert.equal(offers({ facts: { ...facts, durable_snapshot: true } }), false, `durable, ${stage}`);
    assert.equal(offers({ facts: { ...facts, upload_in_flight: true } }), false, `uploading, ${stage}`);
    assert.equal(offers({ placement: 'active' }), false, `not pinned here, ${stage}`);
  }
});

test('the same evacuation explanation covers a restore and a parked stopped sandbox', () => {
  const groups = groupHolds(['restoring', 'stopped'].map((lifecycle) => hold('evacuating', { lifecycle })), 'parked', NOW);
  assert.deepEqual(groups.map((g) => g.key), ['handled_automatically', 'blocks_terminate']);
  for (const group of groups) assert.match(group.kinds[0].explanation, /claimed these sandboxes and has not finished/);
});

test('a truncated read subtracts every listed row, including uncounted rows, from each reason total', () => {
  const holds = [hold('resident'), hold('resident', { counted_by: NOT_COUNTED }), hold('upload_in_flight')];
  const reason_counts = { resident: 5, upload_in_flight: 1, termination_blocking: 15 };
  assert.deepEqual(unlistedReasons({ holds, reason_counts, truncated: true }), [
    { reason: 'resident', missing: 3 }, { reason: 'termination_blocking', missing: 15 },
  ]);
  assert.deepEqual(unlistedReasons({ holds, truncated: true }), []);
  assert.deepEqual(unlistedReasons({ holds, reason_counts, truncated: false }), []);
});

test('one holds filter accepts sandbox references and partial IDs across reasons', () => {
  const id = 'adc454ba-1111-4222-8333-000000000013';
  const compact = id.replaceAll('-', '');
  const target = hold('resident', { sandbox_id: id });
  const rows = [hold('transient', { sandbox_id: OTHER }), target];
  for (const input of [id, compact, `sbx_${id}`, `sandbox:${id}`, `space-sbx-${compact}-g12`, ` "${id.toUpperCase()}" `, '54BA1111', 'SBX_54ba-1111']) {
    const filter = holdSandboxFilter(input);
    assert.ok(filter);
    assert.deepEqual(rows.filter(filter), [target], input);
  }
});

test('empty ID fragments do not open every hold reason', () => {
  for (const input of ['  ', 'sbx_', '-', ' SBX_--- ']) assert.equal(holdSandboxFilter(input), null, input);
});

test('each reason reads as one sentence built from its facts', () => {
  const sentences: Record<(typeof REASONS)[number], [HoldRow, RegExp]> = {
    volume_bound: [
      hold('volume_bound', { lifecycle: 'suspended', placement: 'volume', facts: { ...hold('x').facts, volume_on_node: true } }),
      /^A volume bound to this sandbox has its data on this node, so no drain moves the sandbox\. The drain does not finish until the sandbox is deleted; Undrain returns the node to service\.$/,
    ],
    census_absent: [hold('census_absent'), /^The database says this sandbox is started here, but the node's latest sandbox report does not list it/],
    evacuating: [
      hold('evacuating', { lifecycle: 'suspending', facts: { ...hold('x').facts, evacuation_restore_target: 'paused', restore_attempt_count: 2, next_restore_attempt_at: '2026-01-01T12:05:00Z' } }),
      /^An evacuation is moving this sandbox off this node, to come back paused elsewhere; it has been suspending for 15m 0s\. Its restore has failed 2 times; the next attempt is due /,
    ],
    upload_in_flight: [
      hold('upload_in_flight', { lifecycle: 'suspended', facts: { ...hold('x').facts, upload_in_flight: true, upload_started_at: '2026-01-01T11:58:30Z' } }),
      /^Its snapshot is uploading from this node, started 1m 30s ago; the node is held until the upload finishes\.$/,
    ],
    stuck_transient: [hold('stuck_transient', { lifecycle: 'starting' }), /^It has been starting for 15m 0s, longer than the drain's 10m 0s limit\. A gentle drain keeps waiting; Forced drain marks it failed\.$/],
    transient: [hold('transient', { lifecycle: 'restoring' }), /^It has been restoring for 15m 0s; a transition in progress that usually settles on its own\.$/],
    local_only_snapshot: [hold('local_only_snapshot', { lifecycle: 'suspended' }), /only snapshot is on this node's disk; the drain uploads it, or marks it failed when the snapshot is missing, before the node can go\. A snapshot a gentle drain cannot upload stays listed until Forced drain\.$/],
    resident: [hold('resident', { lifecycle: 'paused' }), /^It has been paused here for 15m 0s\. A gentle drain waits for its owner to suspend or delete it; Forced drain moves it to another node now\.$/],
    termination_blocking: [hold('termination_blocking', { lifecycle: 'stopped' }), /^It has been stopped here for 15m 0s\. The node cannot be terminated while it is stopped here; its owner can start it, which lets a forced drain move it, or delete it\.$/],
  };
  assert.deepEqual(Object.keys(sentences).sort(), [...REASONS].sort());
  for (const reason of REASONS) {
    const [row, pattern] = sentences[reason];
    const stagePhases: Array<[DrainStageType, string | null]> = [['none', null], ['gentle', 'draining'], ['forced', 'draining'], ['parked', 'drained'], ['parked', 'terminating']];
    for (const [stage, phase] of stagePhases) {
      const sentence = holdSentence(row, NOW, 600, stage, phase);
      assert.ok(!/undefined|null|NaN/.test(sentence), `${reason} ${stage}: ${sentence}`);
      assert.match(sentence, /\.$/, `${reason} ${stage}`);
    }
    assert.match(holdSentence(row, NOW, 600, 'gentle', 'draining'), pattern, reason);
  }
  // Facts that are not set are left out rather than shown empty.
  assert.equal(
    holdSentence(hold('upload_in_flight'), NOW, 600, 'gentle', 'draining'),
    'Its snapshot is uploading from this node; the node is held until the upload finishes.',
  );
  assert.equal(
    holdSentence(hold('evacuating', { lifecycle: 'suspending', placement: 'active' }), NOW, 600, 'forced', 'draining'),
    'An evacuation is moving this sandbox off this node, to come back as it was elsewhere; it has been suspending for 15m 0s.',
  );
  assert.match(holdSentence(hold('termination_blocking', { lifecycle: 'quarantined' }), NOW, 600, 'gentle', 'draining'), /until the quarantine is released or the sandbox is deleted\.$/);
});

test('the sentences say what the drain does in each stage', () => {
  const at = (row: HoldRow, stage: DrainStageType, phase: string | null = stage === 'parked' ? 'drained' : stage === 'none' ? null : 'draining') => holdSentence(row, NOW, 600, stage, phase);
  const resident = hold('resident', { lifecycle: 'started' });
  assert.equal(at(resident, 'none'), 'It has been started here for 15m 0s. A forced drain would move it to another node; a gentle drain would wait for its owner to suspend or delete it.');
  assert.equal(at(resident, 'gentle'), 'It has been started here for 15m 0s. A gentle drain waits for its owner to suspend or delete it; Forced drain moves it to another node now.');
  assert.equal(at(resident, 'forced'), 'It has been started here for 15m 0s. The forced drain moves it to another node.');
  assert.equal(at(resident, 'parked'), 'It has been started here for 15m 0s. The drain stopped moving sandboxes when the node became drained; its owner can still suspend or delete it, or Undrain and start a Forced drain to move it.');
  assert.equal(at(resident, 'parked', 'terminating'), 'It has been started here for 15m 0s. The drain stopped moving sandboxes when the node became terminating; its owner can still suspend or delete it.');

  const stuck = hold('stuck_transient', { lifecycle: 'stopping' });
  const limit = "It has been stopping for 15m 0s, longer than the drain's 10m 0s limit.";
  assert.equal(at(stuck, 'forced'), `${limit} The forced drain marks it failed.`);
  assert.equal(at(stuck, 'gentle'), `${limit} A gentle drain keeps waiting; Forced drain marks it failed.`);
  assert.equal(at(stuck, 'none'), `${limit} A forced drain would mark it failed.`);
  assert.equal(at(stuck, 'parked'), `${limit} The drain no longer acts on it now that the node is drained.`);

  const local = hold('local_only_snapshot', { lifecycle: 'suspended' });
  const uploads = "It is suspended and its only snapshot is on this node's disk; the drain uploads it, or marks it failed when the snapshot is missing, before the node can go.";
  assert.equal(at(local, 'forced'), uploads);
  assert.equal(at(local, 'gentle'), `${uploads} A snapshot a gentle drain cannot upload stays listed until Forced drain.`);
  assert.equal(at(local, 'none'), "It is suspended and its only snapshot is on this node's disk; a drain must upload it before the node can go.");
  assert.equal(at(local, 'parked'), "It is suspended and its only snapshot is on this node's disk: use Upload local snapshots before the node can go.");

  // Terminate-blocking rows: who can clear them depends on the stage.
  const blocking = (lifecycle: string) => hold('termination_blocking', { lifecycle });
  assert.equal(at(blocking('deleting'), 'forced'), 'It has been deleting here for 15m 0s; it releases the node when its delete completes.');
  assert.equal(at(blocking('created'), 'forced'), 'It has been created here for 15m 0s. Its owner cannot start it during a forced drain; Undrain lets its owner start it, or deleting it lets the node terminate.');
  const stoppedForced = 'It has been stopped here for 15m 0s. Its owner cannot start it during a forced drain. The drain moves it only if the cluster evacuates stopped sandboxes; otherwise Undrain lets its owner start it, or deleting it lets the node terminate.';
  assert.equal(at(blocking('stopped'), 'forced'), stoppedForced);
  const stoppedParked = 'It has been stopped here for 15m 0s. While the node is drained its owner cannot start it; Undrain lets its owner start it, or deleting it lets the node terminate.';
  assert.equal(at(blocking('stopped'), 'parked'), stoppedParked);
  // The API refuses Undrain on a terminating node, so only a delete clears it.
  assert.equal(
    at(blocking('stopped'), 'parked', 'terminating'),
    'It has been stopped here for 15m 0s. While the node is terminating, its owner cannot start it, so only deleting it lets the node terminate.',
  );
  const stoppedGentle = 'It has been stopped here for 15m 0s. The node cannot be terminated while it is stopped here; its owner can start it, which lets a forced drain move it, or delete it.';
  assert.equal(at(blocking('stopped'), 'gentle'), stoppedGentle);
  assert.equal(at(blocking('stopped'), 'none'), stoppedGentle);

  // Evacuations: onto this node, stopped part-way, or moving off.
  const restoring = hold('evacuating', { lifecycle: 'restoring', placement: 'both', facts: { ...hold('x').facts, evacuation_restore_target: 'started', restore_attempt_count: 1 } });
  assert.equal(at(restoring, 'forced'), 'An evacuation is restoring this sandbox onto this node, to come back started; it has been restoring for 15m 0s. Its restore has failed 1 time.');
  assert.match(at(hold('evacuating', { lifecycle: 'restoring' }), 'forced'), /^An evacuation is restoring this sandbox onto this node, to come back as it was; it has been restoring for 15m 0s\.$/);
  assert.match(at(hold('evacuating', { lifecycle: 'restoring', placement: 'target' }), 'forced'), /^An evacuation is moving this sandbox off this node/);
  const stoppedEvacuation = hold('evacuating', { lifecycle: 'stopped', facts: { ...hold('x').facts, evacuation_restore_target: 'stopped' } });
  const partWay = 'A forced drain began moving this stopped sandbox and did not finish; only a forced drain resumes it. ';
  assert.equal(at(stoppedEvacuation, 'none'), `${partWay}${stoppedGentle}`);
  assert.equal(at(stoppedEvacuation, 'parked'), `${partWay}${stoppedParked}`);
  assert.equal(at(stoppedEvacuation, 'forced'), 'An evacuation is moving this sandbox off this node, to come back stopped elsewhere; it has been stopped for 15m 0s.');

  // A row no gate counts says so after its reason.
  assert.equal(
    at(hold('census_absent', { counted_by: NOT_COUNTED }), 'forced'),
    "The database says this sandbox is started here, but the node's latest sandbox report does not list it: a row with nothing behind it on the node. Under node-census residency neither gate counts it.",
  );
  assert.ok(!/neither gate/.test(at(hold('census_absent'), 'forced')));
});

test('the gates column says which gate counts the row', () => {
  const counted = (terminate: boolean, drain: boolean, gated: boolean) => ({ counted_by: { terminate, drain, drain_with_termination_blocking_gate: gated } });
  assert.equal(holdGatesLabel(counted(true, true, true)), 'drain and terminate');
  assert.equal(holdGatesLabel(counted(false, true, false)), 'drain');
  assert.equal(holdGatesLabel(counted(true, false, true)), 'terminate; drain only with the termination-blocking gate on');
  assert.equal(holdGatesLabel(counted(true, false, false)), 'terminate');
  assert.equal(holdGatesLabel(counted(false, false, false)), 'neither');
});

// ------------------------------------------------------------- live drain confirmation & read ordering

test('verifyDrainBeforeConfirm verifies live server drain state for v2 actions, fails closed on fetch error, and skips v1 actions', async () => {
  // Pure v1 actions do not require a fresh single-node check.
  let fetchCalls = 0;
  assert.equal(
    await verifyDrainBeforeConfirm({
      requiresCheck: false,
      fetchFresh: async () => {
        fetchCalls += 1;
        return { generation: 8 };
      },
      hasChanged: () => true,
    }),
    'proceed',
  );
  assert.equal(fetchCalls, 0);

  // Unchanged live generation proceeds.
  assert.equal(
    await verifyDrainBeforeConfirm({
      requiresCheck: true,
      fetchFresh: async () => ({ drain_engine: 'v2', drain_phase: 'draining', generation: 7 }),
      hasChanged: (fresh) => fresh.generation !== 7 || fresh.drain_phase !== 'draining',
    }),
    'proceed',
  );

  // Stale dialog opened on ranked gen 7 while server already moved to replacement gen 8 -> blocked.
  assert.equal(
    await verifyDrainBeforeConfirm({
      requiresCheck: true,
      fetchFresh: async () => ({ drain_engine: 'v2', drain_phase: 'draining', generation: 8 }),
      hasChanged: (fresh) => fresh.generation !== 7 || fresh.drain_phase !== 'draining',
    }),
    'changed',
  );

  // Drain cancelled on server -> blocked.
  assert.equal(
    await verifyDrainBeforeConfirm({
      requiresCheck: true,
      fetchFresh: async () => ({ drain_engine: undefined, drain_phase: null, generation: null }),
      hasChanged: (fresh) => fresh.generation !== 7 || fresh.drain_phase !== 'draining',
    }),
    'changed',
  );

  // Single-node verification failure fails closed instead of sending a stale action.
  assert.equal(
    await verifyDrainBeforeConfirm({
      requiresCheck: true,
      fetchFresh: async () => {
        throw new Error('503 unavailable');
      },
      hasChanged: () => false,
    }),
    'unavailable',
  );
});

test('fetchBoundedDrainCandidates aborts stalled ranked read, stamps fallback readAtMs, skips fallback on outer abort, and rejects double stall', async () => {
  let clock = 1_000;
  let rankedAborted = false;
  let fallbackCalls = 0;

  const result = await fetchBoundedDrainCandidates(
    (signal) => new Promise<string[]>((_resolve, reject) => {
      signal.addEventListener('abort', () => {
        rankedAborted = true;
        clock = 5_000;
        reject(signal.reason ?? new Error('aborted'));
      });
    }),
    async () => {
      fallbackCalls += 1;
      return ['w-1'];
    },
    15,
    withTimeout,
    () => clock,
  );

  assert.equal(rankedAborted, true);
  assert.equal(fallbackCalls, 1);
  assert.equal(result.fellBack, true);
  assert.deepEqual(result.data, ['w-1']);
  assert.equal(result.readAtMs, 5_000);

  // When outerSignal aborts (e.g. leaving Drain candidates tab), fallback must not start.
  const outer = new AbortController();
  let outerFallbackCalls = 0;
  let outerRejected = false;
  try {
    await fetchBoundedDrainCandidates(
      async () => {
        outer.abort();
        throw new Error('tab closed');
      },
      async () => {
        outerFallbackCalls += 1;
        return ['should-not-run'];
      },
      50,
      withTimeout,
      () => clock,
      outer.signal,
    );
  } catch {
    outerRejected = true;
  }
  assert.equal(outerRejected, true);
  assert.equal(outerFallbackCalls, 0);

  // When both ranked and fallback stall, the helper rejects cleanly.
  let fallbackRejected = false;
  try {
    await fetchBoundedDrainCandidates(
      (signal) => new Promise<string[]>((_resolve, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason ?? new Error('aborted')));
      }),
      (signal) => new Promise<string[]>((_resolve, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason ?? new Error('aborted')));
      }),
      15,
      withTimeout,
    );
  } catch {
    fallbackRejected = true;
  }
  assert.equal(fallbackRejected, true);
});

test('NodesReadTracker clears loading when a newer showLoading:false read settles, and ignores superseded reads', () => {
  const tracker = new NodesReadTracker();
  const initial = tracker.start(true);
  assert.equal(initial.loading, true);
  assert.equal(tracker.isLoading(), true);

  // A post-mutation refresh starts with showLoading: false while initial is still pending.
  const newer = tracker.start(false);
  assert.equal(tracker.isLatest(initial.request), false);
  assert.equal(tracker.isLatest(newer.request), true);
  assert.equal(newer.loading, true);

  // Superseded initial read finishing must NOT clear loading while newer is still running.
  const staleSettled = tracker.settle(initial.request);
  assert.equal(staleSettled.isLatest, false);
  assert.equal(staleSettled.loading, true);
  assert.equal(tracker.isLoading(), true);

  // Newer showLoading: false read finishing MUST clear loading.
  const latestSettled = tracker.settle(newer.request);
  assert.equal(latestSettled.isLatest, true);
  assert.equal(latestSettled.loading, false);
  assert.equal(tracker.isLoading(), false);
});

test('NodesReadTracker orders publication by readAtMs so a later fallback publishes and a late older GET is dropped', () => {
  const tracker = new NodesReadTracker();

  // Request 1 starts ranked at t=1000; Request 2 starts at t=2000 and publishes gen 7.
  const req1 = tracker.start(true);
  const req2 = tracker.start(false);
  assert.deepEqual(tracker.succeed(req2.request, 2_000), { isLatest: true, publish: true });
  tracker.settle(req2.request);

  // Request 1 timed out and issued its fallback GET at t=3000 (> 2000) -> MUST publish gen 8!
  assert.deepEqual(tracker.succeed(req1.request, 3_000), { isLatest: false, publish: true });
  tracker.settle(req1.request);

  // An older GET issued at t=2500 finishing late (< 3000) -> MUST NOT overwrite gen 8.
  const req3 = tracker.start(false);
  assert.deepEqual(tracker.succeed(req3.request, 2_500), { isLatest: true, publish: false });
  tracker.settle(req3.request);

  // A poll issued at t=4000 superseded by a failing manual refresh at t=4500 still publishes.
  const poll = tracker.start(false);
  const manual = tracker.start(false);
  assert.deepEqual(tracker.succeed(poll.request, 4_000), { isLatest: false, publish: true });
  tracker.settle(poll.request);
  tracker.settle(manual.request);
});

test('DrainCandidatesPollPacer backs off repeated failures and resets on success', () => {
  const pacer = new DrainCandidatesPollPacer(10_000, 60_000);
  assert.equal(pacer.canPoll(1_000), true);

  assert.equal(pacer.recordFailure(1_000), 10_000);
  assert.equal(pacer.canPoll(2_000), false);
  assert.equal(pacer.canPoll(10_999), false);
  assert.equal(pacer.canPoll(11_000), true);

  assert.equal(pacer.recordFailure(11_000), 20_000);
  assert.equal(pacer.canPoll(30_999), false);
  assert.equal(pacer.canPoll(31_000), true);

  assert.equal(pacer.recordFailure(31_000), 40_000);
  assert.equal(pacer.recordFailure(71_000), 60_000); // capped at 60s

  pacer.recordSuccess();
  assert.equal(pacer.canPoll(71_001), true);
});

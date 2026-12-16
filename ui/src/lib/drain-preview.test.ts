import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  PREVIEW_ALL_CONCURRENCY,
  failedReadiness,
  isWait,
  pendingCounts,
  previewFailure,
  previewPanel,
  previewPath,
  previewRow,
  previewReadiness,
  readinessSummary,
  refusalsText,
  runBounded,
} from './drain-preview.ts';

const NODE = '0b4f5c1e-7d2a-4c9b-9f31-2a6e8d0c5b17';
const COVERAGE = { gateway_run_dirs: 'enumerated' as const, root_forward_chain: 'absent' as const };

const preview = (over: Record<string, unknown> = {}) => ({
  node_id: NODE,
  evacuated: [],
  pending: [],
  blocked: [],
  orphan_inventory_coverage: COVERAGE,
  ...over,
});

const pending = (sandbox_id: string, wait: string, running = false) => ({ sandbox_id, wait, running });

test('a preview path names the node', () => {
  assert.equal(previewPath(NODE), `/v1/nodes/${NODE}/drain-v2-preview`);
});

// Every `DrainWait` (proto/sandbox/manager/v1/manager.proto): a drain moves
// what it makes durable and what it holds; what it doesn't drive, and any
// wait this console doesn't know, can stall it.
test('only what a drain does not move is a wait', () => {
  for (const wait of ['moving', 'hold']) assert.equal(isWait(wait), false, wait);
  for (const wait of ['external', 'unspecified', 'something_newer']) assert.equal(isWait(wait), true, wait);
});

const CHECKED = '2026-01-01T00:00:00Z';

test('legacy successes and malformed verdicts never render as CLEAN', () => {
  for (const data of [
    preview(),
    preview({ verdict: 'clean' }),
    preview({ verdict: 'clean', checked_at: 'yesterday', reasons: [] }),
    preview({ verdict: 'clean', checked_at: CHECKED, reasons: [{}] }),
    preview({ verdict: 'clean', checked_at: CHECKED, reasons: [], pending: [null] }),
    preview({ verdict: 'clean', checked_at: CHECKED, reasons: [], refusals: ['missing instance'] }),
    preview({ verdict: 'future', checked_at: CHECKED, reasons: [] }),
    preview({ verdict: 'clean', checked_at: CHECKED, reasons: [], orphan_inventory_coverage: undefined }),
    preview({ verdict: 'clean', checked_at: CHECKED, reasons: [], orphan_inventory_coverage: { ...COVERAGE, root_forward_chain: 'unrecognized' } }),
  ]) {
    assert.equal(previewReadiness(data).verdict, 'unknown');
  }
});

test('ordinary planned work does not override the complete server verdict', () => {
  const planned = [pending('a', 'moving', true), pending('b', 'external', true)];
  const value = preview({
    verdict: 'clean', checked_at: CHECKED, reasons: [],
    pending: planned,
  });
  assert.deepEqual(previewReadiness(value), {
    verdict: 'clean', checkedAt: CHECKED, reasons: [], pending: planned, orphanInventoryCoverage: COVERAGE,
  });
});

test('the readiness badge counts a reason once across sources', () => {
  const stopped = { code: 'stopped', sandbox_id: 'a', source: 'node' };
  const result = previewReadiness(preview({
    verdict: 'not_clean', checked_at: CHECKED,
    reasons: [stopped, { ...stopped, source: 'postgres' }, { code: 'quarantined', source: 'node', sandbox_id: 'b' }],
  }));
  assert.equal(readinessSummary(result), '1 stopped, 1 quarantined');
  assert.equal(result.reasons.length, 3, 'details still show both sources');
});

test('unidentified orphans are separate findings', () => {
  const orphan = { code: 'orphan_process', source: 'node' as const };
  assert.equal(readinessSummary({
    verdict: 'not_clean', checkedAt: CHECKED, reasons: [orphan, orphan],
  }), '2 orphan process');
});

test('the pending sandboxes are counted by wait, most common first', () => {
  assert.deepEqual(
    pendingCounts([{ wait: 'moving' }, { wait: 'external' }, { wait: 'moving' }, { wait: 'hold' }]),
    [['moving', 2], ['external', 1], ['hold', 1]],
  );
  assert.deepEqual(pendingCounts([]), []);
});


const apiError = (status: number, body: unknown, message = 'failed') => Object.assign(new Error(message), { status, body });

test('a failed preview is told apart by the reason the API gives', () => {
  assert.equal(previewFailure(apiError(503, { reason: 'node_busy' }, 'busy')).kind, 'busy');
  assert.match(previewFailure(apiError(503, { reason: 'node_busy' }, 'busy')).message, /again in a few seconds/);
  assert.equal(previewFailure(apiError(409, { reason: 'drain_v2_in_progress' }, 'held')).kind, 'draining');
  assert.equal(previewFailure(apiError(409, { reason: 'orphaned_seal' }, 'sealed')).kind, 'orphaned_seal');
  assert.equal(previewFailure(apiError(503, { reason: 'node_unreachable' }, 'node unreachable: refused')).kind, 'unreachable');
  const older = previewFailure(apiError(501, { reason: 'node_version_unsupported' }, 'too old'));
  assert.equal(older.kind, 'unsupported');
  assert.match(older.message, /^too old\. Upgrade the node's sandbox-manager and node-api/);
  assert.deepEqual(previewFailure(apiError(503, { reason: 'node_preview_failed' }, 'drain preview failed: x')), {
    kind: 'error',
    message: 'drain preview failed: x',
    refusals: [],
  });
  assert.deepEqual(previewFailure(apiError(503, { reason: 'database_timeout' }, 'the preview did not finish')), {
    kind: 'error',
    message: 'the preview did not finish',
    refusals: [],
  });
  assert.deepEqual(previewFailure(apiError(404, { error: 'Node not found' }, 'Node not found')), { kind: 'error', message: 'Node not found', refusals: [] });
  assert.deepEqual(previewFailure(new TypeError('fetch failed')), { kind: 'error', message: 'fetch failed', refusals: [] });
  assert.deepEqual(previewFailure(null), { kind: 'error', message: 'Preview failed', refusals: [] });
});

// The two refusals a Direct node gets (`drain_v2_node_refusals` in
// routes/admin/nodes.rs), where `:drain` answers with the first.
const REFUSALS = [
  'drain engine v2 drains Kubernetes nodes only',
  "drain engine v2 needs the node's EC2 instance recorded",
];

test("a failed preview keeps every refusal the API reports, whatever the node's answer", () => {
  for (const [status, reason, kind] of [
    [503, 'node_unreachable', 'unreachable'],
    [501, 'node_version_unsupported', 'unsupported'],
    [503, 'node_preview_failed', 'error'],
  ] as const) {
    const failure = previewFailure(apiError(status, { reason, refusals: REFUSALS }, 'x'));
    assert.equal(failure.kind, kind, reason);
    assert.deepEqual(failure.refusals, REFUSALS, reason);
  }
  assert.deepEqual(previewFailure(apiError(503, { reason: 'node_unreachable', refusals: 'not a list' })).refusals, []);
  assert.equal(refusalsText([]), null);
  assert.equal(
    refusalsText(REFUSALS),
    `Whatever the node answers, :drain would refuse a v2 drain of it: ${REFUSALS[0]}; ${REFUSALS[1]}`,
  );
});

const settling = { code: 'lifecycle_settling', source: 'node', sandbox_id: 'a', detail: 'Starting' };
const conflict = { verdict: 'unknown', checked_at: CHECKED, reason: settling.code, reasons: [settling] };

test('only activity conflicts ask for a recheck without reporting a failed check', () => {
  const waits = [{ ...pending('a', 'external'), reason: 'Starting' }, { ...pending('b', 'external'), reason: 'Deleting' }];
  for (const reasons of [
    [settling, { ...settling, sandbox_id: 'b', detail: 'Deleting' }],
    [{ code: 'activation_in_flight', source: 'postgres', sandbox_id: 'a' }],
    [{ code: 'artifact_in_flight', source: 'node', sandbox_id: 'a' }, { code: 'pool_claim_in_flight', source: 'postgres', sandbox_id: 'b' }],
  ]) {
    const error = apiError(409, { ...conflict, reason: reasons[0].code, reasons, pending: waits });
    const panel = previewPanel(null, previewFailure(error), failedReadiness(error));
    const row = previewRow({ id: NODE }, { ok: false, error });
    assert.equal(panel.errorBox, null);
    assert.equal(row.failure, null);
    assert.deepEqual(panel.readiness, row.readiness);
    assert.equal(row.readiness.verdict, 'unknown');
    assert.match(readinessSummary(row.readiness)!, /Readiness not yet established.*recheck/i);
    assert.deepEqual(row.readiness.reasons, reasons);
    assert.equal(row.readiness.checkedAt, CHECKED);
    assert.deepEqual(row.readiness.pending, waits);
  }
  // A node can ask for a recheck without returning a sandbox report.
  const recheck = apiError(409, { ...conflict, reason: 'node_preview_failed', reasons: [{ code: 'recheck_required', source: 'node' }] });
  assert.equal(previewRow({ id: NODE }, { ok: false, error: recheck }).failure, null);
});

test('activity cannot hide a blocker, malformed evidence, refusal or failed read', () => {
  for (const code of ['stopped', 'future_code', 'invalid_evidence', 'postgres_read_failed', 'drain_in_progress']) {
    const reasons = [settling, { code, source: 'postgres', sandbox_id: 'b' }];
    const error = apiError(409, { ...conflict, reasons });
    const panel = previewPanel(null, previewFailure(error), failedReadiness(error));
    assert.equal(panel.errorBox?.type, 'error', code);
    assert.deepEqual(panel.readiness?.reasons, reasons);
    assert.equal(readinessSummary(panel.readiness!), 'Could not verify readiness', code);
    const row = previewRow({ id: NODE }, { ok: false, error });
    assert.ok(readinessSummary(row.readiness, row.failure)?.includes(code.replaceAll('_', ' ')), code);
  }
  for (const error of [
    ...[401, 403, 500, 503].map(status => apiError(status, conflict)),
    { body: conflict }, new Error('connection reset'),
    apiError(409, { reason: settling.code }),
    apiError(409, { ...conflict, reason: undefined }),
    apiError(409, { ...conflict, reasons: [] }),
    apiError(409, { ...conflict, reasons: [{ ...settling, sandbox_id: undefined }] }),
    apiError(503, { verdict: 'clean', checked_at: CHECKED, reasons: [] }),
    apiError(409, { ...conflict, verdict: 'clean', reasons: [] }),
    apiError(409, { ...conflict, verdict: 'not_clean' }),
    apiError(409, { ...conflict, checked_at: 'invalid' }),
    apiError(409, { ...conflict, reasons: [settling, null] }),
    apiError(409, { ...conflict, pending: [null] }),
    apiError(409, { ...conflict, orphan_inventory_coverage: {} }),
    apiError(409, { ...conflict, reason: 'orphaned_seal' }),
    apiError(409, { ...conflict, reason: 'node_preview_failed' }),
    apiError(409, { ...conflict, blocked: [{ reason: 'blocked' }] }),
    apiError(409, { ...conflict, refusals: [null] }),
    apiError(409, { ...conflict, refusals: REFUSALS }),
  ]) {
    const row = previewRow({ id: NODE }, { ok: false, error });
    assert.equal(row.readiness.verdict, 'unknown');
    assert.equal(readinessSummary(row.readiness), 'Could not verify readiness');
    assert.ok(row.failure);
  }
  // The list must not repeat each blocker in the failure message. Older
  // workers can report a blocker without a corresponding typed reason.
  for (const [status, body] of [[409, conflict], [501, { reason: 'node_version_unsupported' }]] as const) {
    const blocked = [{ reason: 'scan failed' }, { reason: 'volume still attached' }];
    const error = apiError(status, { ...body, refusals: REFUSALS, blocked });
    const row = previewRow({ id: NODE }, { ok: false, error });
    assert.ok(row.failure);
    assert.doesNotMatch(row.failure.message, /scan failed|volume still attached/);
    const panel = previewPanel(null, row.failure, row.readiness);
    assert.equal(panel.errorBox?.refusals, refusalsText(REFUSALS));
    assert.deepEqual(panel.readiness?.blocked, blocked);
  }
});

test('a failed bulk row keeps its readiness UNKNOWN and the failure the API gave', () => {
  const reason = { code: 'node_unreachable', source: 'node' };
  const error = apiError(
    503,
    { reason: 'node_unreachable', refusals: REFUSALS, verdict: 'unknown', checked_at: CHECKED, reasons: [reason] },
    'node unreachable: connection refused',
  );
  assert.deepEqual(previewRow({ id: NODE }, { ok: false, error }), {
    nodeId: NODE,
    readiness: { verdict: 'unknown', checkedAt: CHECKED, reasons: [reason] },
    failure: { kind: 'unreachable', message: 'node unreachable: connection refused', refusals: REFUSALS },
  });
  const value = preview({ verdict: 'clean', checked_at: CHECKED, reasons: [] });
  assert.equal(previewRow({ id: NODE }, { ok: true, value }).failure, null);
});

// The API's answer for a node whose evidence can't establish readiness
// (`drain_preview.rs`): a 200 with the verdict `unknown`, the reasons, and
// `reason` naming the deciding rejection.
const unprovenAnswer = (code: string) => preview({
  verdict: 'unknown',
  checked_at: CHECKED,
  error: 'could not verify v2 drain readiness',
  reason: code,
  reasons: [{ code, source: 'node' }],
  orphan_inventory_coverage: undefined,
});

test('a 200 unknown answer shows UNKNOWN with its reasons, distinct reported blockers and no error box', () => {
  for (const code of ['evidence_limit', 'invalid_evidence', 'orphan_inventory_incomplete']) {
    const answer = { ...unprovenAnswer(code), refusals: REFUSALS };
    const panel = previewPanel(answer, null, null);
    assert.equal(panel.readiness?.verdict, 'unknown', code);
    assert.deepEqual(panel.readiness?.reasons, [{ code, source: 'node' }], code);
    assert.equal(readinessSummary(panel.readiness), 'Could not verify readiness', code);
    assert.equal(panel.errorBox, null, code);
    const row = previewRow({ id: NODE }, { ok: true, value: answer });
    assert.equal(row.failure, null, code);
    assert.equal(row.readiness.verdict, 'unknown', code);
    assert.deepEqual(row.readiness.refusals, REFUSALS);
    assert.deepEqual(row.readiness.reasons.map((r) => r.code), [code]);
  }
  // The API prepends the deciding rejection to the worker's own blockers.
  const reported = { reason: 'volume still attached' };
  const reasons = [
    { code: 'orphan_process', source: 'node' as const, detail: 'untracked process' },
    { code: 'invalid_evidence', source: 'node' as const },
  ];
  const value = {
    ...unprovenAnswer('invalid_evidence'), reasons,
    blocked: [{ reason: 'invalid evidence' }, { reason: 'untracked process' }, reported, reported],
  };
  assert.deepEqual(previewRow({ id: NODE }, { ok: true, value }), {
    nodeId: NODE, failure: null,
    readiness: { verdict: 'unknown', checkedAt: CHECKED, reasons, blocked: [reported] },
  });
});

test('a 503 node_unreachable shows the unreachable label with its message and refusals', () => {
  const reason = { code: 'node_unreachable', source: 'node' };
  const error = apiError(
    503,
    { reason: 'node_unreachable', error: 'node unreachable: connection refused', refusals: REFUSALS, verdict: 'unknown', checked_at: CHECKED, reasons: [reason] },
    'node unreachable: connection refused',
  );
  const panel = previewPanel(null, previewFailure(error), failedReadiness(error));
  assert.equal(panel.readiness?.verdict, 'unknown');
  assert.deepEqual(panel.readiness?.reasons, [reason]);
  assert.deepEqual(panel.errorBox, {
    type: 'warning',
    title: 'Could not check this node (unreachable)',
    message: 'node unreachable: connection refused',
    refusals: refusalsText(REFUSALS),
  });
  assert.deepEqual(previewPanel(null, null, null, true), { readiness: null, errorBox: null });
});

test('at most the bound run at once, items settle as they finish, and results keep their order', async () => {
  // Each item waits on its own gate, which the test opens in a chosen order:
  // no timers, so the order items finish in is the test's, not the clock's.
  const gates = new Map<number, { opened: Promise<void>; open: () => void }>();
  const gate = (i: number) => {
    if (!gates.has(i)) {
      let open!: () => void;
      const opened = new Promise<void>((resolve) => {
        open = resolve;
      });
      gates.set(i, { opened, open });
    }
    return gates.get(i)!;
  };
  const started: number[] = [];
  let inFlight = 0;
  let most = 0;
  const progress: number[] = [];
  const settledOrder: number[] = [];
  const items = Array.from({ length: 11 }, (_, i) => i);
  const running = runBounded(
    items,
    PREVIEW_ALL_CONCURRENCY,
    async (i) => {
      started.push(i);
      inFlight += 1;
      most = Math.max(most, inFlight);
      await gate(i).opened;
      inFlight -= 1;
      if (i === 5) throw new Error('no answer');
      return i * 10;
    },
    (index, _result, settled) => {
      settledOrder.push(index);
      progress.push(settled);
    },
  );
  // Yield to the event loop until item `i` has started.
  const startOf = async (i: number) => {
    for (let turn = 0; turn < 100 && !started.includes(i); turn += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    assert.ok(started.includes(i), `item ${i} never started; started ${started}`);
  };
  await startOf(3);
  assert.deepEqual(started, [0, 1, 2, 3], 'the bound starts four');
  assert.equal(inFlight, 4);
  // Each opened item frees one slot, which the next item takes.
  const openOrder = [3, 1, 0, 6, 2, 5, 4, 8, 7, 10, 9];
  for (const i of openOrder) {
    await startOf(i);
    assert.ok(inFlight <= PREVIEW_ALL_CONCURRENCY, `${inFlight} in flight`);
    gate(i).open();
  }
  const results = await running;
  assert.equal(PREVIEW_ALL_CONCURRENCY, 4);
  assert.equal(most, 4);
  assert.deepEqual(settledOrder, openOrder, 'items settle in the order they finish');
  assert.deepEqual(progress, items.map((i) => i + 1));
  assert.deepEqual(results.map((r) => (r.ok ? r.value : (r.error as Error).message)), [0, 10, 20, 30, 40, 'no answer', 60, 70, 80, 90, 100]);
});

test('once aborted, no further item starts', async () => {
  const controller = new AbortController();
  const started: number[] = [];
  const results = await runBounded(
    [0, 1, 2, 3, 4, 5],
    2,
    async (i) => {
      started.push(i);
      if (i === 1) controller.abort();
      return i;
    },
    undefined,
    controller.signal,
  );
  assert.deepEqual(started, [0, 1]);
  assert.deepEqual(results.map((r) => r.ok), [true, true, false, false, false, false]);
  assert.deepEqual(await runBounded([], 4, async () => 1), []);
});

import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  limitChanges, limitsDocument, limitsUpdate, loadLimits, publicRoutes, readLimits, requestGenerations, validRate,
} from './rate-limits.ts';

const metadata = { version: '42', default_rps: 1000, updated_at: null, updated_by: null };

test('invalid stored limits require an explicit repair using the loaded version', () => {
  for (const limits of ['{"default":0}', '{', '{"default":5}' + ' '.repeat(65536)]) {
    const loaded = loadLimits({ ...metadata, limits });
    assert.equal(loaded.saved, null);
    assert.equal(loaded.stored.limits, limits);
    assert.throws(() => limitsUpdate(loaded, new Map()));
    for (const bad of ['', ' ', '\u0085', '{', '{"default":0}', '[]']) {
      assert.throws(() => limitsUpdate(loaded, bad));
    }
    const update = limitsUpdate(loaded, '{"default":50,"GET /list":25}');
    assert.deepEqual(update, { version: '42', limits: '{"default":50,"GET /list":25}' });
    const repaired = loadLimits({ ...metadata, ...update, version: '43' });
    assert.equal(repaired.saved?.get('GET /list'), '25');
  }
});

test('rotation retries preserve the original bytes and edits use the new rates', () => {
  for (const limits of [' \u0085\n', '{ "default": 1e3 }']) {
    const loaded = loadLimits({ ...metadata, limits });
    assert.ok(loaded.saved);
    assert.deepEqual(limitsUpdate(loaded, loaded.saved), { version: '42', limits });
  }
  assert.throws(() => readLimits('\ufeff'));
  const key = 'GET /' + 'a'.repeat(65523);
  const limits = `{"${key}":1E3}`;
  assert.equal(limits.length, 65536);
  const loaded = loadLimits({ ...metadata, limits });
  const draft = new Map([[key, '1000.0']]);
  assert.equal(JSON.stringify({ [key]: 1000 }).length, 65537);
  assert.deepEqual(limitsUpdate(loaded, draft), { version: '42', limits });
  draft.set(key, '2000');
  assert.deepEqual(limitsUpdate(loaded, draft), { version: '42', limits: `{"${key}":2e3}` });
  draft.set(key, '500');
  assert.deepEqual(limitsUpdate(loaded, draft), { version: '42', limits: `{"${key}":500}` });
});

test('review and write only explicit limits, preserving unlisted routes and fractional RPS', () => {
  const saved = readLimits('{"GET /old":0.25,"GET /list":500,"POST /new":200}');
  const draft = new Map(saved);
  draft.delete('GET /list');
  draft.set('POST /new', '300');
  draft.set('POST /wake', '0.001');
  assert.deepEqual(limitChanges(saved, draft), ['GET /list', 'POST /new', 'POST /wake']);
  assert.deepEqual(JSON.parse(limitsDocument(draft)), {
    'GET /old': 0.25, 'POST /new': 300, 'POST /wake': 0.001,
  });
});

test('an explicit override equal to the default is not inheritance', () => {
  const saved = readLimits('{"default":100,"GET /list":100}');
  const draft = new Map(saved);
  draft.set('default', '100.00');
  assert.deepEqual(limitChanges(saved, draft), []);
  assert.deepEqual(JSON.parse(limitsDocument(draft)), { default: 100, 'GET /list': 100 });
  draft.delete('default');
  assert.deepEqual(limitChanges(saved, draft), ['default']);
  assert.deepEqual(JSON.parse(limitsDocument(draft)), { 'GET /list': 100 });
  assert.equal(limitsDocument(readLimits(null)), '{}');
});

test('invalid documents or unfinished edits cannot be saved as empty or zero', () => {
  for (const doc of ['[]', 'null', '{"a":"1"}', '{"a":null}', '{']) assert.throws(() => readLimits(doc));
  for (const input of ['', ' ', '0', '-3', '0.0009', '1e309', '0xff', '1e']) {
    assert.equal(validRate(input), false);
    assert.throws(() => limitsDocument(new Map([['default', input]])));
  }
});

test('route discovery keeps method, mount and action, not path metadata or data-plane streams', () => {
  assert.deepEqual(publicRoutes({ paths: {
    '/sandboxes/{sandbox_id}:wake': { parameters: [], post: {} },
    '/sessions/{session_id}/events': { get: {} },
    '/templates': { get: {}, post: {} },
  } }), [
    'POST /v1/sandboxes/{sandbox_id}:wake', 'GET /v1/templates', 'POST /v1/templates',
    'POST /api/v1/sandboxes/{sandbox_id}:wake', 'GET /api/v1/templates', 'POST /api/v1/templates',
  ]);
});

test('a load still in flight does not apply over a save', () => {
  const generations = requestGenerations();
  const load = generations.start();
  assert.equal(load(), true);
  generations.supersede();
  assert.equal(load(), false);
});

test('only the latest of overlapping loads applies', () => {
  const generations = requestGenerations();
  const first = generations.start();
  const second = generations.start();
  assert.equal(first(), false);
  assert.equal(second(), true);
});

import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  limitChanges, limitsDocument, publicRoutes, readLimits, requestGenerations, validRate,
} from './rate-limits.ts';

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

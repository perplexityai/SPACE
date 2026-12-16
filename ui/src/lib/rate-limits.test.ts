import assert from 'node:assert/strict';
import { test } from 'node:test';

import { rateLimitsProblem, requestGenerations } from './rate-limits.ts';

test('accepts a limits object', () => {
  assert.equal(rateLimitsProblem('{}'), null);
  assert.equal(rateLimitsProblem('{"default": 500, "POST /v1/sandboxes": 0.5}'), null);
});

test('names what is wrong with a draft', () => {
  for (const draft of ['', '  ', 'nope', '[]', '5', 'null']) {
    assert.notEqual(rateLimitsProblem(draft), null, draft);
  }
  assert.match(rateLimitsProblem('{"POST /v1/sandboxes": 0}') ?? '', /POST \/v1\/sandboxes/);
  assert.notEqual(rateLimitsProblem('{"a": {"cluster": 1}}'), null);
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

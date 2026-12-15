import assert from 'node:assert/strict';
import { test } from 'node:test';

import { rateLimitsProblem } from './rate-limits.ts';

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

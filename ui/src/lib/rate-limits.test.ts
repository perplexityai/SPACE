import assert from 'node:assert/strict';
import { test } from 'node:test';

import { requestGenerations } from './rate-limits.ts';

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

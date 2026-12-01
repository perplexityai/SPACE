import assert from 'node:assert/strict';
import { test } from 'node:test';
import { nextTablePage } from './table-pagination.ts';

test('a sort returns to page 1 at the same page size', () => {
  // antd reports the page the table was on with a sort.
  assert.deepEqual(nextTablePage({ current: 3, pageSize: 50 }, 'sort', { current: 3, pageSize: 50 }), {
    current: 1,
    pageSize: 50,
  });
});

test('a page or size change takes the requested page and size', () => {
  assert.deepEqual(nextTablePage({ current: 1, pageSize: 25 }, 'paginate', { current: 4, pageSize: 25 }), {
    current: 4,
    pageSize: 25,
  });
  assert.deepEqual(nextTablePage({ current: 4, pageSize: 25 }, 'paginate', { current: 2, pageSize: 100 }), {
    current: 2,
    pageSize: 100,
  });
});

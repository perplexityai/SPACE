// With workspace dependencies and Playwright Chromium installed, build ui/
// and run: node --test ui/tests/sandbox-pagination.test.mjs
// Serve only the local build and synthetic responses. No API server is used.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';

async function openSandboxes(t, secondPage, query = '') {
  const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH });
  t.after(() => browser.close());
  const page = await browser.newPage({ serviceWorkers: 'block' });
  page.setDefaultTimeout(5_000);
  const origin = 'https://console.example.test';
  const org = { id: 'org-a', name: 'Example A', slug: 'example-a' };
  const user = { id: 'operator', email: 'operator@example.test', org_id: org.id, role: 'organization_admin' };
  const responses = new Map([
    ['/auth/v1/config', { mode: 'external' }],
    ['/auth/v1/me', { user, org, substrate: 'space' }],
    ['/auth/v1/cluster', { id: 'cluster', managing_org_id: org.id }],
    ['/admin/api/v1/orgs', [org]],
    ['/admin/api/v1/nodes', []],
    ['/admin/api/v1/templates', []],
  ]);
  await page.route('**/*', route => {
    const req = route.request();
    const url = new URL(req.url());
    if (url.origin !== origin || req.method() !== 'GET') return route.abort();
    const path = url.pathname;
    if (path === '/admin/api/v1/sandboxes' && url.searchParams.has('cursor')) {
      const cursor = url.searchParams.get('cursor');
      if (cursor === 'page-two') return route.fulfill(secondPage);
      return route.fulfill({ json: {
        sandboxes: [{ id: '0193a000-0000-7000-8000-000000000001', name: 'first-page', resource_type: 'sandbox', status: 'started' }],
        next_cursor: 'page-two',
      } });
    }
    if (responses.has(path)) return route.fulfill({ json: responses.get(path) });
    const file = req.isNavigationRequest() ? '/index.html' : path;
    if (!/^\/(index\.html|assets\/[\w.-]+)$/.test(file)) return route.abort();
    return route.fulfill({ path: fileURLToPath(new URL('../dist' + file, import.meta.url)) });
  });

  await page.goto(origin + '/dashboard/sandboxes' + query);
  return page;
}

test('a failed Next read hides stale rows but permits returning to the previous page', { timeout: 25_000 }, async t => {
  const page = await openSandboxes(t, { status: 503, json: { error: 'Page unavailable' } });
  const row = page.getByRole('row').filter({ hasText: 'first-page' });
  const next = page.getByRole('button', { name: 'Next', exact: true });
  const previous = page.getByRole('button', { name: 'Previous', exact: true });
  await row.waitFor();
  await next.click();
  await page.getByText(/Could not load page 2/).waitFor();
  assert.equal(await row.count(), 0);
  assert(await previous.isVisible(), 'Previous remains visible');
  assert(await previous.isEnabled());
  assert(await next.isDisabled());
  assert(await page.getByRole('combobox', { name: 'Sandboxes per page' }).isVisible());
  const reload = page.waitForRequest(req => {
    const url = new URL(req.url());
    return url.pathname === '/admin/api/v1/sandboxes' && url.searchParams.get('cursor') === '';
  });
  await previous.click();
  await reload;
  await row.waitFor();
  assert(await previous.isDisabled());
  assert(await next.isEnabled());
});

test('Back from a sandbox rereads the filtered page at its old scroll position and keeps Previous', async t => {
  const sandboxes = Array.from({ length: 25 }, (_, i) => ({
    id: `0193a000-0000-7000-8000-0000000001${String(i).padStart(2, '0')}`,
    name: `second-${i}`, resource_type: 'sandbox', status: 'started',
  }));
  const page = await openSandboxes(t, { json: { sandboxes, next_cursor: null } }, '?triage=running&page_size=25');
  await page.getByRole('button', { name: 'Next', exact: true }).click();
  const row = page.getByRole('row').filter({ hasText: 'second-20' });
  await row.scrollIntoViewIfNeeded();
  const scrollY = await page.evaluate(() => window.scrollY);
  assert(scrollY > 0);
  const address = page.url();
  assert.doesNotMatch(address, /cursor|page-two/);
  await row.getByRole('link').first().click();
  await page.waitForURL('**/dashboard/sandboxes/*');

  const returning = page.waitForRequest(req => {
    const url = new URL(req.url());
    return url.pathname === '/admin/api/v1/sandboxes' && url.searchParams.has('cursor');
  });
  await page.goBack();
  const params = new URL((await returning).url()).searchParams;
  assert.equal(params.get('cursor'), 'page-two');
  assert.equal(params.get('lifecycle'), 'started');
  assert.equal(params.get('limit'), '25');
  await row.waitFor();
  assert.equal(page.url(), address);
  await page.waitForFunction(y => window.scrollY === y, scrollY);
  await page.getByRole('button', { name: 'Previous', exact: true }).click();
  await page.getByRole('row').filter({ hasText: 'first-page' }).waitFor();
});

test('Back restores the lower search results after the supplemental read finishes', async t => {
  const page = await openSandboxes(t, { json: { sandboxes: [], next_cursor: null } });
  const matches = Array.from({ length: 25 }, (_, i) => ({
    id: `0193a000-0000-7000-8000-000000${String(i).padStart(2, '0')}cafe`,
    name: `example-${i}`, resource_type: 'sandbox', status: 'started',
  }));
  await page.route('**/admin/api/v1/sandboxes?*', async route => {
    const params = new URL(route.request().url()).searchParams;
    if (params.get('prefix') === 'cafe') return route.fulfill({ json: { sandboxes: [], next_cursor: null } });
    if (params.get('search') !== 'cafe') return route.fallback();
    return route.fulfill({ json: { sandboxes: matches, next_cursor: null } });
  });

  await page.getByRole('textbox', { name: 'Search sandboxes' }).fill('cafe');
  const row = page.getByRole('row').filter({ hasText: 'example-0' });
  await row.scrollIntoViewIfNeeded();
  const top = await page.evaluate(() => window.scrollY);
  assert.ok(top > 0);
  await row.getByRole('link').first().click();
  await page.waitForURL('**/dashboard/sandboxes/*');
  const delayed = Promise.withResolvers();
  await page.route('**/admin/api/v1/sandboxes?*', async route => {
    if (new URL(route.request().url()).searchParams.get('search') === 'cafe') await delayed.promise;
    return route.fallback();
  });
  const searching = page.waitForRequest(req => new URL(req.url()).searchParams.get('search') === 'cafe');
  await page.goBack();
  await searching;
  await page.getByText('More matches beyond this page', { exact: true }).waitFor();
  await page.waitForFunction(y => document.documentElement.scrollHeight - innerHeight < y, top);
  delayed.resolve();
  await row.waitFor();
  await page.waitForFunction(y => window.scrollY === y, top);
});

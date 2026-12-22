// Build ui/ first, then run: node --test ui/tests/record-pages.test.mjs
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';

test('activity and rate limits keep one page of results across layout changes', async t => {
  const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH });
  t.after(() => browser.close());
  const page = await browser.newPage({ serviceWorkers: 'block', reducedMotion: 'reduce' });
  page.setDefaultTimeout(5000);
  const origin = 'https://console.example.test';
  const org = { id: 'org-a', name: 'Example', slug: 'example' };
  const user = { id: 'operator', email: 'admin@example.test', org_id: org.id, role: 'organization_admin' };
  const records = Array.from({ length: 28 }, (_, i) => ({
    id: String(i), created_at: '2026-01-01T00:00:00Z', org_id: org.id,
  }));
  const responses = new Map([
    ['/auth/v1/config', { mode: 'external' }],
    ['/auth/v1/me', { user, org, substrate: 'space' }],
    ['/auth/v1/cluster', { id: 'cluster', managing_org_id: org.id }],
    ['/admin/api/v1/orgs', [org]],
    ['/admin/api/v1/sandboxes', []],
    ['/admin/api/v1/operations', records.map(r => ({
      ...r, state: 'succeeded', kind: 'create_sandbox', target_type: 'sandbox', target_id: r.id,
    }))],
    ['/admin/api/v1/audit-events', { events: records.map(r => ({
      ...r, method: 'POST', path: '/templates/' + r.id, success: true, status_code: 201, duration_ms: 5,
    })) }],
    ['/admin/api/v1/rate-limits', {
      default_rps: 100, limits: null, version: null,
      routes: ['GET /sandboxes/{sandboxID}', 'POST /e2b/api/v2/sandboxes/{sandboxID}/connect', 'GET /new-operation'],
    }],
    ['/api/openapi.json', { paths: Object.fromEntries(records.slice(0, 14).map(r => ['/items/' + r.id, { get: {} }])) }],
  ]);
  await page.route('**/*', route => {
    const req = route.request();
    const url = new URL(req.url());
    if (url.origin !== origin || req.method() !== 'GET') return route.abort();
    if (responses.has(url.pathname)) return route.fulfill({ json: responses.get(url.pathname) });
    const file = req.isNavigationRequest() ? '/index.html' : url.pathname;
    if (!/^\/(index\.html|assets\/[\w.-]+)$/.test(file)) return route.abort();
    return route.fulfill({ path: fileURLToPath(new URL('../dist' + file, import.meta.url)) });
  });

  for (const route of ['operations', 'audit', 'rate-limits']) {
    await page.setViewportSize({ width: 1280, height: 800 });
    await page.goto(origin + '/dashboard/' + route);
    const rows = page.locator('main tr[data-row-key]:visible');
    await rows.first().waitFor();
    if (route === 'rate-limits') {
      const search = page.getByRole('textbox', { name: 'Search routes' });
      // Only the server knows new operations. Don't supplement its catalog with OpenAPI.
      assert.deepEqual(await rows.evaluateAll(els => els.map(el => el.dataset.rowKey)),
        responses.get('/admin/api/v1/rate-limits').routes);
      await search.fill('GET /sandboxes/{sandboxID}');
      assert.equal(await rows.count(), 1);
      // Older servers omit the catalog. Paginate the native OpenAPI fallback.
      responses.set('/admin/api/v1/rate-limits', { default_rps: 100, limits: null, version: null });
      await page.reload();
      await rows.nth(24).waitFor();
    }
    assert.equal(await rows.count(), 25);
    if (route === 'operations') {
      const badge = rows.first().getByText('succeeded', { exact: true });
      assert.ok(await badge.evaluate(el => {
        const range = document.createRange();
        range.selectNodeContents(el);
        return range.getClientRects().length === 1 && el.scrollWidth <= el.clientWidth;
      }), 'success state must fit on one line without clipping');
    }
    await page.locator('main .ant-pagination-next:visible').click();
    await rows.nth(3).waitFor({ state: 'hidden' });
    assert.equal(await rows.count(), 3);
    const first = await rows.first().boundingBox();
    const header = await page.getByRole('banner').boundingBox();
    assert.ok(first.y >= header.y + header.height && first.y < 800, 'next page starts below the header');

    await page.setViewportSize({ width: 390, height: 844 });
    const cards = page.locator('main .space-mobile-row:visible');
    await cards.first().waitFor();
    assert.equal(await cards.count(), 3);
    await page.getByRole('button', { name: 'Previous page', exact: true }).press('Enter');
    await cards.nth(24).waitFor();
    assert.equal(await cards.count(), 25);
    await page.getByRole('button', { name: 'Next page', exact: true }).press('Enter');
    await cards.nth(3).waitFor({ state: 'hidden' });
    assert.equal(await cards.count(), 3);
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  }
});

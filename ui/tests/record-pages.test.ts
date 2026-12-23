import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { openPage } from './browser.ts';

test('activity and rate limits keep one page of results across layout changes', async t => {
  const page = await openPage(t, { reducedMotion: 'reduce' });
  const origin = 'https://console.example.test';
  const org = { id: 'org-a', name: 'Example', slug: 'example' };
  const user = { id: 'operator', email: 'admin@example.test', org_id: org.id, role: 'organization_admin' };
  const records = Array.from({ length: 28 }, (_, i) => ({
    id: String(i), created_at: '2026-01-01T00:00:00Z', org_id: org.id,
  }));
  const limitsPath = '/admin/api/v1/rate-limits';
  const policy = { 'GET /custom': 10 };
  const ecw = 'GET /sandboxes/{sandboxID}';
  const limits = {
    default_rps: 100, limits: JSON.stringify(policy), version: '1',
    routes: [ecw, 'POST /e2b/api/v2/sandboxes/{sandboxID}/connect', 'GET /new-operation'],
  };
  let update: { limits: string; version: string } | undefined;
  let specRequests = 0;
  const responses = new Map<string, unknown>([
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
    [limitsPath, limits],
    ['/api/openapi.json', { paths: Object.fromEntries(records.slice(0, 14).map(r => ['/items/' + r.id, { get: {} }])) }],
  ]);
  await page.route('**/*', route => {
    const req = route.request();
    const url = new URL(req.url());
    if (url.origin !== origin) return route.abort();
    if (url.pathname === limitsPath && req.method() === 'PUT') {
      const body: unknown = req.postDataJSON();
      assert.ok(body && typeof body === 'object' &&
        'limits' in body && typeof body.limits === 'string' &&
        'version' in body && typeof body.version === 'string');
      update = { ...body, limits: body.limits, version: body.version };
      return route.fulfill({ json: {
        ...limits, limits: update.limits, version: '2', routes: [ecw, 'GET /auth/v1/me'],
      } });
    }
    if (req.method() !== 'GET') return route.abort();
    if (url.pathname === '/api/openapi.json') specRequests++;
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
      assert.deepEqual(await rows.evaluateAll(els => els.map(el => el.getAttribute('data-row-key'))),
        [...Object.keys(policy), ...limits.routes]);
      await search.fill(ecw);
      await rows.nth(1).waitFor({ state: 'hidden' });
      assert.equal(await rows.count(), 1);
      await rows.getByText('Set limit').click();
      await rows.getByLabel('RPS for ' + ecw, { exact: true }).fill('225');
      await page.getByText('Review changes').click();
      await page.getByText('Save and rotate pods').click();
      await page.getByText('Saved. API pod rotation requested.').waitFor();
      assert.ok(update);
      assert.deepEqual(Object.keys(update).sort(), ['limits', 'version']);
      assert.equal(update.version, '1');
      assert.deepEqual(JSON.parse(update.limits), { ...policy, [ecw]: 225 });
      await search.clear();
      await rows.nth(2).waitFor();
      assert.deepEqual(await rows.evaluateAll(els => els.map(el => el.getAttribute('data-row-key'))),
        [...Object.keys(policy), ecw, 'GET /auth/v1/me']);
      assert.equal(specRequests, 0);
      // Older servers omit the catalog. Paginate the native OpenAPI fallback.
      responses.set(limitsPath, { default_rps: 100, limits: null, version: null });
      await page.reload();
      await rows.nth(24).waitFor();
      assert.ok(specRequests > 0);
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
    assert.ok(first && header);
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

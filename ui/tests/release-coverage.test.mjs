// Build ui/ first, then run: node --test ui/tests/release-coverage.test.mjs
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';

const org = { id: 'org-a', name: 'Example', slug: 'example' };
const user = { id: 'operator', email: 'operator@example.test', org_id: org.id, role: 'organization_admin' };
const template = { name: 'demo', org_id: org.id, desired_state: 'present', content_hash: 'a'.repeat(40) };
const release = {
  id: 'release-1', template_name: template.name, content_hash: template.content_hash,
  created_at: '2026-01-01T00:00:00Z', tags: ['latest'], warm_pools: [],
};
const worker = {
  node: { id: 'worker-a', role: 'worker' }, reachable: true, error: null,
  builds: [{ ...template, snapshots: [{ vcpu: 1, memory_mib: 512 }] }],
};
const responses = new Map([
  ['/auth/v1/config', { mode: 'external' }],
  ['/auth/v1/me', { user, org, substrate: 'space' }],
  ['/auth/v1/cluster', { id: 'cluster', managing_org_id: org.id }],
  ['/admin/api/v1/orgs/org-a', org],
  ['/admin/api/v1/sandboxes', []],
  ['/admin/api/v1/templates/demo', template],
  ['/admin/api/v1/templates/demo/base-snapshot-policy', { ensure_base_snapshot: false }],
  ['/admin/api/v1/template-releases', [release]],
]);

async function openReleases(t, inventory) {
  const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH });
  t.after(() => browser.close());
  const page = await browser.newPage({ viewport: { width: 390, height: 844 }, serviceWorkers: 'block' });
  page.setDefaultTimeout(5_000);
  const origin = 'https://console.example.test';
  await page.route('**/*', route => {
    const req = route.request();
    const url = new URL(req.url());
    if (url.origin !== origin || req.method() !== 'GET') return route.abort();
    const path = url.pathname;
    if (path === '/admin/api/v1/nodes/templates') return inventory(route);
    if (responses.has(path)) return route.fulfill({ json: responses.get(path) });
    const file = req.isNavigationRequest() ? '/index.html' : path;
    if (!/^\/(index\.html|assets\/[\w.-]+)$/.test(file)) return route.abort();
    return route.fulfill({ path: fileURLToPath(new URL('../dist' + file, import.meta.url)) });
  });
  await page.goto(origin + '/dashboard/templates/demo?tab=releases');
  return page;
}

test('release coverage can recover from an outage and disclose snapshots on observed workers', async t => {
  let offline = true;
  const page = await openReleases(t, route => offline
    ? route.fulfill({ status: 503, json: { error: 'Inventory offline' } })
    : route.fulfill({ json: [worker, {
      node: { id: 'worker-b', role: 'worker' }, reachable: true, error: 'Read failed', builds: [],
    }] }));
  const panel = page.getByRole('tabpanel', { name: /Releases/ });
  await panel.getByText('Unavailable', { exact: true }).waitFor();
  assert.doesNotMatch(await panel.innerText(), /%|missing/);
  await page.getByRole('button', { name: 'Refresh template', exact: true }).click();
  await page.getByText('Templates refreshed', { exact: true }).waitFor();
  offline = false;
  await panel.getByRole('button', { name: 'Retry' }).click();
  await panel.getByText('Partial node inventory').waitFor();
  assert.match(await panel.innerText(), /1 node excluded/);
  await panel.getByText('1 / 1 observed workers (100%)').waitFor();
  await panel.getByRole('button', { name: 'Tags and details' }).click();
  await panel.getByText('1 with base snapshot').waitFor();
});

test('returning to Releases hides old coverage until inventory answers', async t => {
  const pending = Promise.withResolvers();
  let returning = false;
  const page = await openReleases(t, async route => {
    if (!returning) return route.fulfill({ json: [worker] });
    await pending.promise;
    return route.fulfill({ json: [{ ...worker, builds: [] }] });
  });
  const panel = page.getByRole('tabpanel', { name: /Releases/ });
  await panel.getByText('1 / 1 workers (100%)').waitFor();
  await panel.getByRole('button', { name: 'Tags and details' }).click();
  await panel.getByText('1 with base snapshot').waitFor();
  await page.getByRole('tab', { name: 'Overview' }).click();
  await page.getByText('Template details').waitFor();
  returning = true;
  try {
    await page.getByRole('tab', { name: /Releases/ }).click();
    await panel.getByText('Refreshing coverage…').waitFor();
    assert.doesNotMatch(await panel.innerText(), /100%|0 missing|with base snapshot/);
  } finally {
    pending.resolve();
  }
  await panel.getByText('1 missing').waitFor();
});

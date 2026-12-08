// Page helpers shared by the steps and the capture flows.
import type { APIResponse, Browser, BrowserContext, Locator, Page, Route } from 'playwright';

import type { Config } from './config.ts';
import { redact, type Recorder } from './recorder.ts';
import type { SeedState } from './seed.ts';

export interface Ctx {
  page: Page;
  context: BrowserContext;
  rec: Recorder;
  config: Config;
  seed: SeedState | null;
  // A per-run tag for objects a mutating step creates and deletes again.
  runTag: string;
  // Shared between steps of one run (for example a sandbox a step created).
  shared: Record<string, string>;
}

// Every IPv4 address outside 127.0.0.0/8 in `text` as 127.0.0.<its last
// octet>, so distinct hosts stay distinct.
export function loopbackAddresses(text: string): string {
  return text.replace(/\b(\d{1,3})\.\d{1,3}\.\d{1,3}\.(\d{1,3})\b/g, (address, first, last) => (first === '127' ? address : `127.0.0.${last}`));
}

// With --loopback-hosts: the JSON responses to the page's /admin/ and /api/
// requests reach it with their IPv4 literals rewritten by `loopbackAddresses`
// (a Kind node's address among them). Nothing else is: a hostname, an IPv6
// address, any other response or an event stream reaches the screenshots and
// videos as it is. A redirect is handed to the page unfollowed, as the
// console would get it.
export async function showLoopbackHostsOnly(context: BrowserContext): Promise<void> {
  await context.route((url) => /^\/(admin|api)\//.test(url.pathname), async (route) => {
    if ((route.request().headers().accept ?? '').includes('text/event-stream')) return route.fallback();
    const response = await route.fetch({ maxRedirects: 0 });
    if (!(response.headers()['content-type'] ?? '').includes('json')) return route.fulfill({ response });
    return route.fulfill({ response, body: loopbackAddresses(await response.text()) });
  });
}

// A button on the page: its visible text, whitespace collapsed, and its
// accessible name. An icon inside a button lends the name its label, so the
// name of a button showing "Check v2 drain readiness" is "eye Check v2 drain readiness".
export interface ButtonCandidate {
  text: string;
  name: string;
}

// The index of the one button `label` names: by its visible text, or by its
// whole accessible name, either exactly, so a label never picks a longer
// button that only starts with it. Null when no button matches; an error
// when more than one does, since clicking the first would be a guess.
export function clickTarget(buttons: ButtonCandidate[], label: string): number | null {
  const wanted = label.trim().replace(/\s+/g, ' ');
  const matches = buttons.flatMap((button, index) => (button.text === wanted || button.name === wanted ? [index] : []));
  if (matches.length > 1) {
    throw new Error(`--click ${JSON.stringify(label)} matches ${matches.length} buttons: ${matches.map((i) => JSON.stringify(buttons[i].text || buttons[i].name)).join(', ')}`);
  }
  return matches.length ? matches[0] : null;
}

// The page's visible buttons as `clickTarget` reads them.
export async function buttonCandidates(page: Page): Promise<{ locator: Locator; candidate: ButtonCandidate }[]> {
  const found = [];
  for (const locator of await page.getByRole('button').all()) {
    const text = (await locator.innerText().catch(() => '')).trim().replace(/\s+/g, ' ');
    const snapshot = await locator.ariaSnapshotJSON({ depth: 1 }).catch(() => null);
    const node = Array.isArray(snapshot) ? snapshot[0] : null;
    const name = node && typeof node === 'object' && !Array.isArray(node) && typeof node.name === 'string' ? node.name : text;
    found.push({ locator, candidate: { text, name } });
  }
  return found;
}

export async function newContext(
  browser: Browser,
  { viewport = { width: 1440, height: 900 }, videoDir }: { viewport?: { width: number; height: number }; videoDir?: string } = {},
): Promise<BrowserContext> {
  const context = await browser.newContext({ viewport, ...(videoDir ? { recordVideo: { dir: videoDir, size: viewport } } : {}) });
  // The `next dev` issue badge sits over the sidebar's Log out button.
  await context.addInitScript({
    content: "document.addEventListener('DOMContentLoaded', () => { const s = document.createElement('style'); s.textContent = 'nextjs-portal { display: none !important; }'; document.head.appendChild(s); });",
  });
  // Record antd message toasts, which vanish before a screenshot.
  await context.addInitScript(() => {
    const w = window as unknown as { __toasts: { type: string; text: string }[] };
    w.__toasts = [];
    const observe = () => new MutationObserver((mutations) => {
      for (const mutation of mutations) {
        for (const node of Array.from(mutation.addedNodes)) {
          const el = node as HTMLElement;
          if (!el.querySelectorAll) continue;
          const notices = el.matches?.('.ant-message-notice') ? [el] : Array.from(el.querySelectorAll('.ant-message-notice'));
          for (const notice of notices) {
            const type = notice.querySelector('.ant-message-error') ? 'error'
              : notice.querySelector('.ant-message-warning') ? 'warning'
              : notice.querySelector('.ant-message-success') ? 'success' : 'info';
            w.__toasts.push({ type, text: (notice as HTMLElement).innerText.trim() });
          }
        }
      }
    }).observe(document.documentElement, { childList: true, subtree: true });
    if (document.documentElement) observe(); else document.addEventListener('DOMContentLoaded', observe);
  });
  return context;
}

export async function takeToasts(page: Page): Promise<{ type: string; text: string }[]> {
  return page.evaluate(() => {
    const w = window as unknown as { __toasts?: { type: string; text: string }[] };
    // A notice can be seen twice as antd mounts it; report each text once.
    const seen = new Set<string>();
    const out = (w.__toasts ?? []).filter((t) => !seen.has(`${t.type}|${t.text}`) && seen.add(`${t.type}|${t.text}`) !== undefined);
    w.__toasts = [];
    return out;
  });
}

export async function settle(page: Page, ms = 1500): Promise<void> {
  await page.waitForLoadState('domcontentloaded');
  // Most pages poll, so the network may never go idle; bound the wait.
  await page.waitForLoadState('networkidle', { timeout: 5000 }).catch(() => {});
  await page.waitForTimeout(ms);
}

export async function visit(c: Ctx, route: string, ms = 1500): Promise<void> {
  await c.page.goto(`${c.config.baseUrl}${route}`, { waitUntil: 'domcontentloaded', timeout: 30_000 });
  await settle(c.page, ms);
}

// The page body without the sidebar, so menu labels never satisfy a check.
export function content(page: Page): Locator {
  return page.locator('main.ant-layout-content, .ant-layout-content').first();
}

export async function text(page: Page): Promise<string> {
  const main = content(page);
  const target = (await main.count()) ? main : page.locator('body');
  return (await target.innerText()).replace(/\s+/g, ' ');
}

export async function pickSelect(page: Page, select: Locator, option: string): Promise<void> {
  await select.click();
  const item = page.locator('.ant-select-dropdown:visible .ant-select-item-option', { hasText: option }).first();
  await item.waitFor({ timeout: 5000 });
  await item.click();
}

// `okName` matches the confirm button's accessible name, which starts with
// its icon's label when it has one.
export async function confirmPopover(page: Page, okName?: RegExp): Promise<void> {
  const pop = page.locator('.ant-popover:visible, .ant-popconfirm:visible').last();
  await pop.waitFor({ timeout: 5000 });
  const button = okName
    ? pop.getByRole('button', { name: okName })
    : pop.locator('.ant-btn-primary, .ant-btn-dangerous').last();
  await button.click();
}

// An admin API call from the page, with the console's own session. With
// `timeoutMs`, a call that has not answered by then is aborted and reads as
// status 0, so a poll's deadline holds.
export async function adminFetch(
  page: Page, method: string, apiPath: string, body?: unknown, { timeoutMs }: { timeoutMs?: number } = {},
): Promise<{ status: number; json: any }> {
  return page.evaluate(async ({ method, apiPath, body, timeoutMs }) => {
    const token = localStorage.getItem('token');
    try {
      const response = await fetch(apiPath, {
        method,
        headers: {
          'content-type': 'application/json',
          ...(token ? { authorization: `Bearer ${token}` } : {}),
          ...(method !== 'GET' ? { 'idempotency-key': crypto.randomUUID() } : {}),
        },
        body: body === undefined ? undefined : JSON.stringify(body),
        redirect: 'error',
        signal: timeoutMs === undefined ? undefined : AbortSignal.timeout(Math.max(1, timeoutMs)),
      });
      const raw = await response.text();
      let json: unknown = null;
      try { json = JSON.parse(raw); } catch { /* not JSON */ }
      return { status: response.status, json };
    } catch (err) {
      if (timeoutMs !== undefined && err instanceof DOMException && err.name === 'TimeoutError') return { status: 0, json: null };
      throw err;
    }
  }, { method, apiPath, body, timeoutMs });
}

export async function signIn(c: Ctx, email: string, password: string): Promise<void> {
  await c.page.evaluate(() => localStorage.removeItem('token')).catch(() => {});
  await visit(c, '/login', 1000);
  await c.page.getByLabel('Email').fill(email);
  await c.page.getByLabel('Password').fill(password);
  await c.page.getByRole('button', { name: /sign in|log in|login/i }).click();
  await c.page.waitForURL(/\/dashboard/, { timeout: 20_000 }).catch(() => {});
  await settle(c.page, 2000);
}

export async function waitForStatus(c: Ctx, id: string, want: string[], timeoutMs = 180_000): Promise<string> {
  const deadline = Date.now() + timeoutMs;
  let last = '';
  while (Date.now() < deadline) {
    const response = await adminFetch(c.page, 'GET', `/admin/api/v1/sandboxes/${id}`, undefined, { timeoutMs: Math.min(15_000, deadline - Date.now()) });
    last = response.json?.status ?? `http ${response.status}`;
    if (want.includes(last)) return last;
    await c.page.waitForTimeout(2000);
  }
  return last;
}

// The last 8 hex digits, the short label the console shows for a sandbox ID.
export function shortLabel(id: string): string {
  return id.replace(/^sbx_/, '').replaceAll('-', '').slice(-8);
}

// Send an intercepted request on to the server without following a
// redirect. A 3xx answer is refused: the request fails in the page, and
// this returns null.
export async function fetchWithoutRedirect(route: Route): Promise<APIResponse | null> {
  const response = await route.fetch({ maxRedirects: 0 });
  if (response.status() >= 300 && response.status() < 400) {
    await route.abort('blockedbyclient');
    return null;
  }
  return response;
}

// What the page receives instead of a new API key's secret: the API Keys
// page shows the secret once, in a dialog, and the loop answers the create
// request itself (`page.route`) with this in its place, so the browser never
// holds a live key and no screenshot or video frame can show one.
export const SECRET_PLACEHOLDER = 'console-loop-placeholder-not-a-key';

// Replace every `secret` string in a parsed JSON value; returns how many.
function replaceSecrets(value: unknown): number {
  if (!value || typeof value !== 'object') return 0;
  let count = 0;
  for (const [field, inner] of Object.entries(value)) {
    if (field === 'secret' && typeof inner === 'string' && inner !== SECRET_PLACEHOLDER) {
      (value as Record<string, unknown>)[field] = SECRET_PLACEHOLDER;
      count += 1;
    } else {
      count += replaceSecrets(inner);
    }
  }
  return count;
}

// Whether a response body is JSON that carries a `secret` string.
export function carriesSecret(text: string): boolean {
  try {
    return replaceSecrets(JSON.parse(text)) > 0;
  } catch {
    return false;
  }
}

// A response body with every `secret` replaced, and anything else shaped
// like a key redacted; the created key's ID when the body carries one.
export function withoutSecret(text: string): { body: string; replaced: boolean; id?: string } {
  let parsed: { api_key?: { id?: unknown } } | null = null;
  try { parsed = JSON.parse(text); } catch { /* not JSON */ }
  if (!parsed || typeof parsed !== 'object') return { body: redact(text), replaced: false };
  const replaced = replaceSecrets(parsed) > 0;
  const id = typeof parsed.api_key?.id === 'string' ? parsed.api_key.id : undefined;
  return { body: redact(JSON.stringify(parsed)), replaced, id };
}

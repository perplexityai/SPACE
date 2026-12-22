import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { TestContext } from 'node:test';
import { fileURLToPath } from 'node:url';
import { chromium, type BrowserContextOptions } from 'playwright';

const root = fileURLToPath(new URL('./browser_runtime/', import.meta.url));
const CHROMIUM_PATH = join(root, 'chrome-headless-shell-linux64/chrome-headless-shell');
const scratch = process.env.TEST_TMPDIR;
assert.ok(scratch, 'Run via bazel test //ui/tests:tests_test');
// Playwright creates a fresh --user-data-dir and artifacts directory under os.tmpdir().
process.env.TMPDIR = scratch;
const fontconfig = join(scratch, 'fonts.conf');
await writeFile(fontconfig, `<fontconfig>
  <dir>${root}fonts</dir>
  <cachedir>${scratch}/font-cache</cachedir>
</fontconfig>`);

const env = {
  HOME: scratch,
  TMPDIR: scratch,
  XDG_CACHE_HOME: join(scratch, 'cache'),
  XDG_CONFIG_HOME: join(scratch, 'config'),
  XDG_DATA_HOME: join(scratch, 'data'),
  XDG_RUNTIME_DIR: scratch,
  LD_LIBRARY_PATH: join(root, 'lib'),
  FONTCONFIG_FILE: fontconfig,
};

export async function openPage(
  t: TestContext,
  options: Pick<BrowserContextOptions, 'viewport' | 'reducedMotion'> = {},
) {
  const browser = await chromium.launch({ executablePath: CHROMIUM_PATH, env });
  t.after(() => browser.close());
  const page = await browser.newPage({ ...options, serviceWorkers: 'block' });
  page.setDefaultTimeout(5_000);
  // Cold navigation parses the whole dashboard bundle under parallel test load.
  // Give it Playwright's standard budget without relaxing action or assertion waits.
  page.setDefaultNavigationTimeout(30_000);
  return page;
}

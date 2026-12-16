import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { dirname, isAbsolute, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import MarkdownIt from 'markdown-it';
import { applySchemaCatalog } from './schema-catalog.mjs';

const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, '../..');
const output = resolve(root, 'target/docs/api');
const raw = readFileSync(process.argv[2], 'utf8');
const spec = JSON.parse(raw);
// Node 22's reviver context preserves the original numeric spelling.
const exact = JSON.parse(raw, (key, value, context) =>
  typeof value === 'number' && Number.isInteger(value) && !Number.isSafeInteger(value) ? context.source : value);
const methods = new Set(['get', 'put', 'post', 'delete', 'options', 'head', 'patch', 'trace']);
const operations = Object.entries(spec.paths).flatMap(([path, item]) =>
  Object.entries(item).filter(([method]) => methods.has(method))
    .map(([method, operation]) => ({ path, method, ...operation })));
assert.equal(spec.openapi, '3.1.0');
assert.ok(operations.length);
assert.equal(new Set(operations.map(op => op.operationId)).size, operations.length);
for (const op of operations) assert.equal(op['x-space-status'], 'stable');

// Refuse unresolved or external references; browsing never fetches schemas.
function checkRefs(value) {
  if (!value || typeof value !== 'object') return;
  if (value.$ref) {
    assert.ok(value.$ref.startsWith('#/'), `External reference: ${value.$ref}`);
    const target = value.$ref.slice(2).split('/').reduce(
      (node, part) => node?.[part.replaceAll('~1', '/').replaceAll('~0', '~')], spec);
    assert.notEqual(target, undefined, `Missing reference: ${value.$ref}`);
  }
  Object.values(value).forEach(checkRefs);
}
checkRefs(spec);

// Bazel sandboxed doc actions intentionally omit `.git` and the host `git`
// binary so builds remain hermetic and cacheable. `bazel/docs_runner.py`
// stages only declared Bazel inputs into a fresh temporary tree and sets
// SPACE_DOCS_BAZEL_STAGED=1, SPACE_DOCS_COMMIT, and SPACE_DOCS_STAGED_MANIFEST.
// The clean-checkout check is inapplicable because no untracked host files
// enter the staged tree, and tracked-file checks validate against the staged
// manifest. Direct non-Bazel runs preserve the real `git` guards.
const bazelStaged = process.env.SPACE_DOCS_BAZEL_STAGED === '1';
const docsCommit = process.env.SPACE_DOCS_COMMIT;
let stagedManifest = null;
const loadStagedManifest = () => {
  if (stagedManifest === null) {
    const manifestPath = process.env.SPACE_DOCS_STAGED_MANIFEST;
    assert.ok(manifestPath, 'SPACE_DOCS_BAZEL_STAGED=1 requires SPACE_DOCS_STAGED_MANIFEST');
    stagedManifest = new Set(
      readFileSync(manifestPath, 'utf8').split(/\r?\n/).map(line => line.trim()).filter(Boolean),
    );
  }
  return stagedManifest;
};
const git = (...args) => {
  if (bazelStaged && docsCommit) {
    if (args.length === 2 && args[0] === 'rev-parse' && args[1] === 'HEAD') return docsCommit;
    if (args[0] === 'status') return '';
    if (args.length === 3 && args[0] === 'ls-files' && args[1] === '--error-unmatch') {
      const rel = args[2];
      const full = resolve(root, rel);
      assert.ok(
        rel && !isAbsolute(rel) && !rel.split('/').includes('..') && !rel.split('/').includes('.git')
        && loadStagedManifest().has(rel)
        && existsSync(full) && statSync(full).isFile(),
        `Untracked or missing file: ${rel}`,
      );
      return rel;
    }
    throw new Error(`Unsupported git command in SPACE_DOCS_BAZEL_STAGED mode: ${args.join(' ')}`);
  }
  return execFileSync('git', args, { cwd: root, encoding: 'utf8' }).trim();
};
const commit = git('rev-parse', 'HEAD');
const metadata = {
  commit,
  dirty: Boolean(git('status', '--porcelain', '--untracked-files=normal')),
  openapiSha256: createHash('sha256').update(raw).digest('hex'),
  renderer: `redoc ${JSON.parse(readFileSync(resolve(here, 'node_modules/redoc/package.json'))).version}`,
  operations: operations.map(({ method, path, operationId }) => ({ method, path, operationId })),
};
const md = new MarkdownIt({ html: false });
const renderLink = md.renderer.rules.link_open || ((tokens, idx, options, env, self) =>
  self.renderToken(tokens, idx, options));
md.renderer.rules.link_open = (tokens, idx, options, env, self) => {
  const token = tokens[idx];
  const href = token.attrGet('href');
  // Keep source navigation useful when the output is served on its own.
  if (href && !/^(?:[a-z]+:|#)/i.test(href)) {
    const [path, fragment] = href.split('#');
    const repoPath = relative(root, resolve(here, path));
    assert.ok(repoPath !== '..' && !repoPath.startsWith('../') && !isAbsolute(repoPath));
    git('ls-files', '--error-unmatch', repoPath);
    token.attrSet('href', `https://github.com/perplexityai/SPACE/blob/${commit}/${repoPath}${fragment ? `#${fragment}` : ''}`);
  }
  return renderLink(tokens, idx, options, env, self);
};
const overview = md.render(readFileSync(resolve(here, 'index.md'), 'utf8').replace(/^# SPACE API\n/, ''));
rmSync(output, { recursive: true, force: true });
mkdirSync(output, { recursive: true });
writeFileSync(resolve(output, 'openapi.json'), raw);
const bundle = readFileSync(resolve(here, 'node_modules/redoc/bundles/redoc.standalone.js'), 'utf8');
const remoteIcon = 'https://cdn.redoc.ly/redoc/logo-mini.svg';
assert.equal(bundle.split(remoteIcon).length, 2, 'Review the offline attribution patch after a Redoc upgrade');
// Retain Redocly's linked text attribution, but suppress its decorative CDN
// image. No external assets should be requested, even when browsing offline.
writeFileSync(resolve(output, 'redoc.standalone.js'), bundle.replace(remoteIcon,
  'data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7'));
for (const file of readdirSync(resolve(here, 'node_modules/redoc/bundles'))) {
  if (file.endsWith('.LICENSE.txt')) cpSync(resolve(here, 'node_modules/redoc/bundles', file), resolve(output, file));
}
cpSync(resolve(here, 'node_modules/redoc/LICENSE'), resolve(output, 'REDOC-LICENSE'));
cpSync(resolve(here, 'reference.css'), resolve(output, 'reference.css'));
cpSync(resolve(here, 'schema-navigation.js'), resolve(output, 'schema-navigation.js'));
cpSync(resolve(here, 'reference-theme.js'), resolve(output, 'reference-theme.js'));
const themeFiles = JSON.parse(execFileSync('python3', [
  resolve(root, 'docs/site/theme_assets.py'), resolve(output, 'theme'),
], { encoding: 'utf8' }));
const options = JSON.parse(readFileSync(resolve(here, 'redoc-options.json')));
// Presentation only: avoid JS rounding int64 bounds. Preserve the exact bound
// in the field description; the downloaded document remains byte-identical.
function annotateBounds(value, original) {
  if (!value || typeof value !== 'object') return;
  if (value['x-space-status'] === 'incubating') {
    value.description = `**Experimental: outside the supported contract.**\n\n${value.description || ''}`;
  }
  for (const key of ['minimum', 'maximum', 'exclusiveMinimum', 'exclusiveMaximum']) {
    if (Number.isInteger(value[key]) && !Number.isSafeInteger(value[key])) {
      value.description = `${value.description || ''}\n\nExact \`${key}\`: \`${original[key]}\`.`;
      delete value[key];
    }
  }
  // Redoc displays const constraints, but its sampler needs an explicit
  // example and its union chooser otherwise labels every frame "object".
  if (value.const !== undefined && value.example === undefined) value.example = value.const;
  for (const variant of value.oneOf || []) {
    const tag = variant.properties?.type?.const;
    if (typeof tag === 'string' && !variant.title) variant.title = tag;
  }
  for (const [key, child] of Object.entries(value)) annotateBounds(child, original?.[key]);
  // Redoc takes parameter text from the Parameter Object, not its schema.
  if (value.in && value.schema) {
    for (const key of ['minimum', 'maximum', 'exclusiveMinimum', 'exclusiveMaximum']) {
      if (typeof original?.schema?.[key] === 'string') {
        value.description = `${value.description || ''}\n\nExact \`${key}\`: \`${original.schema[key]}\`.`;
      }
    }
  }
}
annotateBounds(spec, exact);
// Navigation and samples are presentation-only. The downloadable OpenAPI
// above remains the canonical exporter bytes, including its original tags.
const groups = {
  Sandboxes: ['listSandboxes', 'createSandbox', 'getSandbox', 'deleteSandbox', 'pauseSandbox', 'suspendSandbox', 'wakeSandbox', 'setSandboxTimeout'],
  'Commands and processes': ['createCommand', 'listProcesses', 'getProcess', 'killProcess', 'signalProcess'],
  'Operation polling': ['getOperation'],
  'Event streams': ['streamSessionEvents'],
};
assert.deepEqual(Object.values(groups).flat().sort(), operations.map(op => op.operationId).sort());
spec.tags = Object.keys(groups).map(name => ({ name }));
for (const path of Object.values(spec.paths)) {
  for (const [method, operation] of Object.entries(path)) {
    if (!methods.has(method)) continue;
    operation.tags = [Object.keys(groups).find(name => groups[name].includes(operation.operationId))];
    if (operation.operationId !== 'streamSessionEvents') continue;
    const response = operation.responses['200'];
    const excerpts = md.parse(response.description, {}).filter(token => token.type === 'fence' && token.info === 'text');
    assert.equal(excerpts.length, 1, 'Review the canonical SSE excerpt before rendering it');
    assert.match(response.description, /Excerpt, not a complete stream/);
    response.content['text/event-stream'].examples = {
      excerpt: { summary: 'Excerpt, not a complete stream', value: excerpts[0].content },
    };
  }
}
const schemaCatalog = applySchemaCatalog(spec);
writeFileSync(resolve(output, 'reference.js'),
  `const spec = ${JSON.stringify(spec)};
// Keep authored HTML in the document so combined builds can localize its
// pinned source links without changing the API contract or renderer bundle.
spec.info.description = '# Overview\\n\\n' + document.getElementById('overview').innerHTML + '\\n\\n' + spec.info.description;
Redoc.init(spec, referenceTheme(${JSON.stringify(options)}), document.getElementById('reference'), error => {
  if (error) { document.body.dataset.renderError = String(error); throw error; }
  enhanceSchemaNavigation(${JSON.stringify(schemaCatalog)}, document.querySelector('.docs-utility').getBoundingClientRect().bottom);
  initializeDocsMenu();
  document.body.dataset.renderReady = 'true';
});\n`);
writeFileSync(resolve(output, 'index.html'), `<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; connect-src 'none'; worker-src blob:; base-uri 'none'; form-action 'none'">
<title>SPACE API</title><link rel="stylesheet" href="theme/curiosity.css"><link rel="stylesheet" href="reference.css">
<script src="theme/system-theme.js"></script>
</head><body>
<header class="docs-header">
<div class="docs-branding">
<button class="docs-menu-toggle" type="button" aria-label="Toggle navigation" aria-expanded="false" aria-controls="reference-menu" hidden>
<svg viewBox="0 0 24 24" aria-hidden="true" focusable="false"><path d="M4 6h16M4 12h16M4 18h16" fill="none" stroke="currentColor" stroke-width="2"/></svg>
</button>
<a class="docs-brand" href="https://github.com/perplexityai/SPACE/blob/${commit}/docs/introduction.md"><strong>SPACE</strong> ${md.utils.escapeHtml(spec.info.version)}</a>
</div>
<nav class="docs-sections" aria-label="Documentation sections">
<a href="https://github.com/perplexityai/SPACE/blob/${commit}/docs/introduction.md">Guide</a>
<a href="index.html" aria-current="page">API reference</a>
<a class="docs-github" href="https://github.com/perplexityai/SPACE">GitHub →</a></nav></header>
<nav class="docs-utility" aria-label="API reading controls">
<a href="openapi.json" download>Download OpenAPI</a></nav>
<template id="overview">${overview}</template>
<section id="reference" aria-label="Endpoint reference"></section>
<footer><a href="build.json">Build details</a></footer>
<script src="redoc.standalone.js"></script><script src="reference-theme.js"></script><script src="schema-navigation.js"></script><script src="theme/mobile-menu.js"></script><script src="reference.js"></script>
</body></html>\n`);
metadata.files = {
  ...Object.fromEntries(readdirSync(output).filter(file => file !== 'theme').map(file => [
    file, createHash('sha256').update(readFileSync(resolve(output, file))).digest('hex'),
  ])),
  ...Object.fromEntries(Object.entries(themeFiles).map(([file, hash]) => [`theme/${file}`, hash])),
};
writeFileSync(resolve(output, 'build.json'), `${JSON.stringify(metadata, null, 2)}\n`);
console.log(`Built ${operations.length} operations from ${commit}${metadata.dirty ? ' (dirty)' : ''} in target/docs/api`);

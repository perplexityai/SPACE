import assert from 'node:assert/strict';
import { once } from 'node:events';
import http from 'node:http';
import { test, type TestContext } from 'node:test';

const host = '127.0.0.1';

async function origin(t: TestContext, server: http.Server): Promise<string> {
  t.after(() => { server.close(); });
  if (!server.listening) await once(server, 'listening');
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  return `http://${host}:${address.port}`;
}

function upstream(t: TestContext, name: string): Promise<string> {
  const stub = http.createServer((req, res) => {
    res.writeHead(202);
    res.end(`${name} ${req.method} ${req.url}`);
  });
  return origin(t, stub.listen(0, host));
}

test('built console assets and runtime service routing', async (t) => {
  // The Kind chart supplies these at process startup, not at Vite build time.
  process.env.HOSTNAME = host;
  process.env.PORT = '0';
  process.env.NEXT_PUBLIC_API_URL = await upstream(t, 'api');
  process.env.NEXT_PUBLIC_ADMIN_API_URL = '';
  process.env.NEXT_PUBLIC_DATA_PLANE_URL = await upstream(t, 'data-plane');
  const { server } = await import('./server.js');
  const ui = await origin(t, server);

  const health = await fetch(ui + '/healthz');
  assert.equal(health.status, 200);
  assert.equal(await health.text(), 'ok');

  for (const variant of ['new', 'legacy']) {
    const headers = { cookie: `space_ui=${variant}` };
    const index = await fetch(ui, { headers });
    assert.equal(index.status, 200);
    const html = await index.text();
    assert.ok(html.includes(`"uiVariant":"${variant}"`));
    const script = html.match(/<script\b[^>]*\bsrc="(\/assets\/[^"]+\.js)"/);
    assert.ok(script, `missing built ${variant} script`);
    const asset = await fetch(ui + script[1], { headers });
    assert.equal(asset.status, 200);
    assert.match(asset.headers.get('content-type') ?? '', /javascript/);
    assert.ok((await asset.arrayBuffer()).byteLength > 0);
  }

  for (const [path, target] of [
    ['/api/check?key=value', 'api'],
    ['/auth/check', 'api'],
    ['/admin/check', 'api'],
    ['/v1/sessions/check?stream=1', 'data-plane'],
  ]) {
    const response = await fetch(ui + path, { method: 'POST' });
    assert.equal(response.status, 202, path);
    assert.equal(await response.text(), `${target} POST ${path}`);
  }
});

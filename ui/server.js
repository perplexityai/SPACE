import fs from 'node:fs';
import http from 'node:http';
import https from 'node:https';
import net from 'node:net';
import path from 'node:path';
import tls from 'node:tls';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const DIST_DIR = path.resolve(__dirname, 'dist');
const PORT = Number(process.env.PORT || 3000);
const HOSTNAME = process.env.HOSTNAME || '0.0.0.0';
const PROXY_TIMEOUT_MS = Number(process.env.PROXY_TIMEOUT_MS || 600_000);

const defaultDataPlaneUrl =
  process.env.NODE_ENV === 'development' ? 'http://localhost:8090' : 'http://space-data-plane:8090';

const apiOrigin = process.env.NEXT_PUBLIC_API_URL || 'http://localhost:8080';
const adminApiOrigin = process.env.NEXT_PUBLIC_ADMIN_API_URL || apiOrigin;
const dataPlaneOrigin = process.env.NEXT_PUBLIC_DATA_PLANE_URL || defaultDataPlaneUrl;

const PROXY_ROUTES = [
  { prefix: '/api', target: new URL(apiOrigin) },
  { prefix: '/auth', target: new URL(apiOrigin) },
  { prefix: '/admin', target: new URL(adminApiOrigin) },
  { prefix: '/v1/sessions', target: new URL(dataPlaneOrigin) },
];

const MIME_TYPES = {
  '.css': 'text/css; charset=utf-8',
  '.html': 'text/html; charset=utf-8',
  '.ico': 'image/x-icon',
  '.js': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.map': 'application/json; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.png': 'image/png',
  '.svg': 'image/svg+xml',
  '.txt': 'text/plain; charset=utf-8',
  '.woff': 'font/woff',
  '.woff2': 'font/woff2',
};

function parseDashboardUrl(value) {
  const configuredUrl = typeof value === 'string' ? value.trim() : '';
  if (!configuredUrl || !URL.canParse(configuredUrl)) return null;
  const url = new URL(configuredUrl);
  if (url.protocol !== 'https:' || url.username || url.password) return null;
  return url.href;
}

function configuredLink(name, hides) {
  const configured = process.env[name];
  const url = parseDashboardUrl(configured);
  if (configured && configured.trim() && !url) {
    console.warn(`${name} must be an HTTPS URL without credentials; hiding ${hides}`);
  }
  return url;
}

const runtimeConfig = {
  datadogDashboardUrl: configuredLink('SPACE_UI_DATADOG_DASHBOARD_URL', 'the dashboard link'),
  datadogLogsUrl: configuredLink('SPACE_UI_DATADOG_LOGS_URL', 'the logs link'),
};

const indexTemplatePath = path.join(DIST_DIR, 'index.html');
const indexHtml = fs
  .readFileSync(indexTemplatePath, 'utf8')
  .replace(
    '<!--__SPACE_UI_CONFIG__-->',
    `<script>window.__SPACE_UI_CONFIG__=${JSON.stringify(runtimeConfig).replace(/</g, '\\u003c')};</script>`,
  );
const indexHtmlBuffer = Buffer.from(indexHtml, 'utf8');

function matchProxyTarget(rawUrl) {
  const pathname = (rawUrl || '/').split('?')[0];
  for (const route of PROXY_ROUTES) {
    if (pathname === route.prefix || pathname.startsWith(`${route.prefix}/`)) {
      return route.target;
    }
  }
  return null;
}

function buildForwardedHeaders(req, target) {
  const headers = { ...req.headers, host: target.host };
  const remoteAddr = req.socket && req.socket.remoteAddress;
  if (remoteAddr) {
    headers['x-forwarded-for'] = headers['x-forwarded-for']
      ? `${headers['x-forwarded-for']}, ${remoteAddr}`
      : remoteAddr;
  }
  if (!headers['x-forwarded-host'] && req.headers.host) {
    headers['x-forwarded-host'] = req.headers.host;
  }
  if (!headers['x-forwarded-proto']) {
    headers['x-forwarded-proto'] = 'http';
  }
  return headers;
}

function joinTargetPath(target, rawUrl) {
  const basePath = target.pathname.endsWith('/') ? target.pathname.slice(0, -1) : target.pathname;
  return `${basePath}${rawUrl || '/'}`;
}

function proxyHttpRequest(req, res, target) {
  const client = target.protocol === 'https:' ? https : http;
  let activeUpstreamRes = null;

  const upstreamReq = client.request(
    {
      protocol: target.protocol,
      hostname: target.hostname,
      port: target.port || (target.protocol === 'https:' ? 443 : 80),
      method: req.method,
      path: joinTargetPath(target, req.url),
      headers: buildForwardedHeaders(req, target),
      timeout: PROXY_TIMEOUT_MS,
    },
    (upstreamRes) => {
      activeUpstreamRes = upstreamRes;
      res.writeHead(upstreamRes.statusCode || 502, upstreamRes.headers);

      upstreamRes.on('error', () => {
        if (!res.destroyed) res.destroy();
      });

      upstreamRes.on('close', () => {
        if (!upstreamRes.complete && !res.writableEnded && !res.destroyed) {
          res.destroy();
        }
      });

      upstreamRes.pipe(res);
    },
  );

  upstreamReq.on('timeout', () => {
    upstreamReq.destroy(new Error('Upstream proxy timeout'));
  });

  upstreamReq.on('error', () => {
    if (!res.headersSent) {
      res.writeHead(502, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Bad Gateway');
    } else if (!res.destroyed) {
      res.destroy();
    }
  });

  req.on('aborted', () => {
    upstreamReq.destroy();
    if (activeUpstreamRes && !activeUpstreamRes.destroyed) {
      activeUpstreamRes.destroy();
    }
  });

  res.on('close', () => {
    if (!res.writableEnded) {
      upstreamReq.destroy();
      if (activeUpstreamRes && !activeUpstreamRes.destroyed) {
        activeUpstreamRes.destroy();
      }
    }
  });

  req.pipe(upstreamReq);
}

function proxyUpgradeRequest(req, clientSocket, head, target) {
  const port = Number(target.port || (target.protocol === 'https:' ? 443 : 80));
  const upstreamSocket =
    target.protocol === 'https:'
      ? tls.connect({ host: target.hostname, port, servername: target.hostname })
      : net.connect({ host: target.hostname, port });

  upstreamSocket.setTimeout(PROXY_TIMEOUT_MS);
  clientSocket.setTimeout(PROXY_TIMEOUT_MS);

  const cleanup = () => {
    if (!upstreamSocket.destroyed) upstreamSocket.destroy();
    if (!clientSocket.destroyed) clientSocket.destroy();
  };

  upstreamSocket.on('error', cleanup);
  clientSocket.on('error', cleanup);
  upstreamSocket.on('timeout', cleanup);

  const onConnect = () => {
    const headers = buildForwardedHeaders(req, target);
    const requestLines = [
      `${req.method || 'GET'} ${joinTargetPath(target, req.url)} HTTP/${req.httpVersion || '1.1'}`,
    ];
    for (const [key, value] of Object.entries(headers)) {
      if (value === undefined) continue;
      if (Array.isArray(value)) {
        for (const v of value) requestLines.push(`${key}: ${v}`);
      } else {
        requestLines.push(`${key}: ${value}`);
      }
    }
    upstreamSocket.write(`${requestLines.join('\r\n')}\r\n\r\n`);
    if (head && head.length > 0) upstreamSocket.write(head);
    upstreamSocket.pipe(clientSocket);
    clientSocket.pipe(upstreamSocket);
  };

  if (target.protocol === 'https:') {
    upstreamSocket.once('secureConnect', onConnect);
  } else {
    upstreamSocket.once('connect', onConnect);
  }
}

function resolveStaticFile(rawUrl) {
  const pathname = (rawUrl || '/').split('?')[0];
  let decoded;
  try {
    decoded = decodeURIComponent(pathname);
  } catch {
    return null;
  }
  const relative = decoded.replace(/^\/+/, '');
  if (!relative) return null;
  const fullPath = path.resolve(DIST_DIR, relative);
  if (!fullPath.startsWith(`${DIST_DIR}${path.sep}`)) return null;
  try {
    const stat = fs.statSync(fullPath);
    if (stat.isFile()) return { fullPath, stat, pathname: decoded };
  } catch {
    return null;
  }
  return null;
}

const server = http.createServer((req, res) => {
  const pathname = (req.url || '/').split('?')[0];

  if (pathname === '/healthz' && (req.method === 'GET' || req.method === 'HEAD')) {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(req.method === 'HEAD' ? undefined : 'ok');
    return;
  }

  const proxyTarget = matchProxyTarget(req.url);
  if (proxyTarget) {
    proxyHttpRequest(req, res, proxyTarget);
    return;
  }

  if (req.method !== 'GET' && req.method !== 'HEAD') {
    res.writeHead(405, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Method Not Allowed');
    return;
  }

  const staticFile = resolveStaticFile(req.url);
  if (staticFile && staticFile.fullPath !== indexTemplatePath) {
    const ext = path.extname(staticFile.fullPath).toLowerCase();
    const contentType = MIME_TYPES[ext] || 'application/octet-stream';
    const isImmutable =
      staticFile.pathname.startsWith('/assets/') || staticFile.pathname.startsWith('/fonts/');
    res.writeHead(200, {
      'Content-Type': contentType,
      'Content-Length': staticFile.stat.size,
      'Cache-Control': isImmutable ? 'public, max-age=31536000, immutable' : 'no-cache',
    });
    if (req.method === 'HEAD') {
      res.end();
      return;
    }
    fs.createReadStream(staticFile.fullPath).pipe(res);
    return;
  }

  // SPA fallback to index.html with runtime configuration.
  res.writeHead(200, {
    'Content-Type': 'text/html; charset=utf-8',
    'Content-Length': indexHtmlBuffer.length,
    'Cache-Control': 'no-store',
  });
  res.end(req.method === 'HEAD' ? undefined : indexHtmlBuffer);
});

server.on('upgrade', (req, socket, head) => {
  const proxyTarget = matchProxyTarget(req.url);
  if (!proxyTarget) {
    socket.destroy();
    return;
  }
  proxyUpgradeRequest(req, socket, head, proxyTarget);
});

server.requestTimeout = 0;
server.headersTimeout = 60_000;

server.listen(PORT, HOSTNAME, () => {
  console.log(`space-ui listening on http://${HOSTNAME}:${PORT}`);
});

function shutdown() {
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5_000).unref();
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

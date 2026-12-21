import fs from 'node:fs';
import http from 'node:http';
import https from 'node:https';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const DIST_DIR = path.resolve(__dirname, 'dist');
const LEGACY_DIST_DIR = path.resolve(DIST_DIR, '_legacy');
const UI_VARIANT_COOKIE = 'space_ui';
const UI_VARIANT_MAX_AGE_SECS = 60 * 60 * 24 * 30;
const PORT = Number(process.env.PORT || 3000);
const HOSTNAME = process.env.HOSTNAME || '0.0.0.0';
const PROXY_TIMEOUT_MS = Number(process.env.PROXY_TIMEOUT_MS || 600_000);

const defaultDataPlaneUrl =
  process.env.NODE_ENV === 'development' ? 'http://localhost:8090' : 'http://space-data-plane:8090';

const apiOrigin = process.env.NEXT_PUBLIC_API_URL || 'http://localhost:8080';
const adminApiOrigin = process.env.NEXT_PUBLIC_ADMIN_API_URL || apiOrigin;
const dataPlaneOrigin = process.env.NEXT_PUBLIC_DATA_PLANE_URL || defaultDataPlaneUrl;

const PROXY_ROUTES = [
  { prefix: '/api', target: new URL(apiOrigin), ws: false },
  { prefix: '/auth', target: new URL(apiOrigin), ws: false },
  { prefix: '/admin', target: new URL(adminApiOrigin), ws: false },
  { prefix: '/v1/sessions', target: new URL(dataPlaneOrigin), ws: true },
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

const baseRuntimeConfig = {
  datadogDashboardUrl: configuredLink('SPACE_UI_DATADOG_DASHBOARD_URL', 'the dashboard link'),
  datadogLogsUrl: configuredLink('SPACE_UI_DATADOG_LOGS_URL', 'the logs link'),
};

function renderIndexBuffer(templatePath, variant, legacyUiAvailable) {
  const cfg = {
    ...baseRuntimeConfig,
    legacyUiAvailable,
    uiVariant: variant,
  };
  const html = fs
    .readFileSync(templatePath, 'utf8')
    .replace(
      '<!--__SPACE_UI_CONFIG__-->',
      `<script>window.__SPACE_UI_CONFIG__=${JSON.stringify(cfg).replace(/</g, '\\u003c')};</script>`,
    );
  return Buffer.from(html, 'utf8');
}

const indexTemplatePath = path.join(DIST_DIR, 'index.html');
const legacyIndexTemplatePath = path.join(LEGACY_DIST_DIR, 'index.html');
const HAS_LEGACY = fs.existsSync(legacyIndexTemplatePath);
const DEFAULT_VARIANT =
  HAS_LEGACY && (process.env.SPACE_UI_DEFAULT_VARIANT || '').trim().toLowerCase() === 'legacy'
    ? 'legacy'
    : 'new';

const indexHtmlBuffer = renderIndexBuffer(indexTemplatePath, 'new', HAS_LEGACY);
const legacyIndexHtmlBuffer = HAS_LEGACY
  ? renderIndexBuffer(legacyIndexTemplatePath, 'legacy', true)
  : null;

function parseUiCookie(cookieHeader) {
  if (typeof cookieHeader !== 'string' || !cookieHeader) return null;
  for (const part of cookieHeader.split(';')) {
    const idx = part.indexOf('=');
    if (idx === -1) continue;
    const key = part.slice(0, idx).trim();
    if (key !== UI_VARIANT_COOKIE) continue;
    const val = part.slice(idx + 1).trim().toLowerCase();
    if (val === 'legacy' || val === 'new') return val;
  }
  return null;
}

function selectUiVariant(req) {
  if (!HAS_LEGACY) return 'new';
  return parseUiCookie(req.headers.cookie) || DEFAULT_VARIANT;
}

function isHttpsRequest(req) {
  const proto = String(req.headers['x-forwarded-proto'] || '').split(',')[0].trim().toLowerCase();
  return proto === 'https';
}

function buildVariantCookieHeader(variant, secure) {
  return `${UI_VARIANT_COOKIE}=${variant}; Path=/; Max-Age=${UI_VARIANT_MAX_AGE_SECS}; HttpOnly; SameSite=Lax${secure ? '; Secure' : ''}`;
}

function parseVariantToggleRedirect(rawUrl) {
  if (!HAS_LEGACY || !rawUrl || !rawUrl.includes('ui=')) return null;
  if (!rawUrl.startsWith('/') || rawUrl.startsWith('//')) return null;
  let parsed;
  try {
    parsed = new URL(rawUrl, 'http://localhost');
  } catch {
    return null;
  }
  if (parsed.origin !== 'http://localhost') return null;
  const requested = (parsed.searchParams.get('ui') || '').trim().toLowerCase();
  if (requested !== 'legacy' && requested !== 'new') return null;
  parsed.searchParams.delete('ui');
  const nextQuery = parsed.searchParams.toString();
  const safePathname = `/${parsed.pathname.replace(/^\/+/, '')}`;
  const location = `${safePathname}${nextQuery ? `?${nextQuery}` : ''}`;
  return { variant: requested, location };
}

function matchProxyRoute(rawUrl) {
  const pathname = (rawUrl || '/').split('?')[0];
  for (const route of PROXY_ROUTES) {
    if (pathname === route.prefix || pathname.startsWith(`${route.prefix}/`)) {
      return route;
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

function writeRawResponseHead(socket, statusCode, statusMessage, rawHeaders, forceClose = false) {
  const lines = [`HTTP/1.1 ${statusCode} ${statusMessage || http.STATUS_CODES[statusCode] || ''}`.trimEnd()];
  for (let i = 0; i < rawHeaders.length; i += 2) {
    const key = rawHeaders[i];
    const value = rawHeaders[i + 1];
    const lower = key.toLowerCase();
    if (
      forceClose &&
      (lower === 'connection' || lower === 'transfer-encoding' || lower === 'trailer')
    ) {
      continue;
    }
    lines.push(`${key}: ${value}`);
  }
  if (forceClose) lines.push('Connection: close');
  socket.write(`${lines.join('\r\n')}\r\n\r\n`);
}

function proxyUpgradeRequest(req, clientSocket, head, target) {
  const client = target.protocol === 'https:' ? https : http;
  const upstreamReq = client.request({
    protocol: target.protocol,
    hostname: target.hostname,
    port: target.port || (target.protocol === 'https:' ? 443 : 80),
    method: req.method || 'GET',
    path: joinTargetPath(target, req.url),
    headers: buildForwardedHeaders(req, target),
    timeout: PROXY_TIMEOUT_MS,
  });

  let settled = false;
  let activeUpstreamRes = null;
  let activeUpstreamSocket = null;

  const destroyUpstream = () => {
    if (!upstreamReq.destroyed) upstreamReq.destroy();
    if (activeUpstreamRes && !activeUpstreamRes.destroyed) activeUpstreamRes.destroy();
    if (activeUpstreamSocket && !activeUpstreamSocket.destroyed) activeUpstreamSocket.destroy();
  };

  const cleanup = () => {
    destroyUpstream();
    if (!clientSocket.destroyed) clientSocket.destroy();
  };

  clientSocket.on('error', cleanup);
  clientSocket.on('close', destroyUpstream);

  upstreamReq.on('upgrade', (upstreamRes, upstreamSocket, upstreamHead) => {
    settled = true;
    activeUpstreamSocket = upstreamSocket;

    if (clientSocket.destroyed) {
      upstreamSocket.destroy();
      return;
    }

    upstreamSocket.setTimeout(PROXY_TIMEOUT_MS);
    clientSocket.setTimeout(PROXY_TIMEOUT_MS);

    upstreamSocket.on('error', cleanup);
    upstreamSocket.on('timeout', cleanup);
    clientSocket.on('timeout', cleanup);

    writeRawResponseHead(
      clientSocket,
      upstreamRes.statusCode || 101,
      upstreamRes.statusMessage || 'Switching Protocols',
      upstreamRes.rawHeaders,
    );
    if (upstreamHead && upstreamHead.length > 0) clientSocket.write(upstreamHead);
    if (head && head.length > 0) upstreamSocket.write(head);

    upstreamSocket.pipe(clientSocket);
    clientSocket.pipe(upstreamSocket);
  });

  upstreamReq.on('response', (upstreamRes) => {
    settled = true;
    activeUpstreamRes = upstreamRes;

    if (clientSocket.destroyed) {
      upstreamRes.destroy();
      return;
    }

    writeRawResponseHead(
      clientSocket,
      upstreamRes.statusCode || 502,
      upstreamRes.statusMessage || '',
      upstreamRes.rawHeaders,
      true,
    );
    upstreamRes.on('error', cleanup);
    upstreamRes.pipe(clientSocket);
  });

  upstreamReq.on('timeout', () => {
    upstreamReq.destroy(new Error('Upstream upgrade timeout'));
  });

  upstreamReq.on('error', () => {
    if (!settled && !clientSocket.destroyed) {
      clientSocket.end('HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
    }
  });

  upstreamReq.end();
}

function isNormalizedAssetPath(rawUrl) {
  const pathname = (rawUrl || '/').split('?')[0];
  let decoded;
  try {
    decoded = decodeURIComponent(pathname);
  } catch {
    return false;
  }
  const normalized = path.posix.normalize(decoded);
  return normalized.startsWith('/assets/') && normalized.length > '/assets/'.length;
}

function resolveStaticFile(rawUrl, rootDir, forbidLegacyPrefix) {
  const pathname = (rawUrl || '/').split('?')[0];
  let decoded;
  try {
    decoded = decodeURIComponent(pathname);
  } catch {
    return null;
  }
  const relative = decoded.replace(/^\/+/, '');
  if (!relative) return null;
  if (forbidLegacyPrefix && (relative === '_legacy' || relative.startsWith('_legacy/'))) {
    return null;
  }
  const fullPath = path.resolve(rootDir, relative);
  if (!fullPath.startsWith(`${rootDir}${path.sep}`)) return null;
  if (
    forbidLegacyPrefix &&
    (fullPath === LEGACY_DIST_DIR || fullPath.startsWith(`${LEGACY_DIST_DIR}${path.sep}`))
  ) {
    return null;
  }
  try {
    const stat = fs.statSync(fullPath);
    if (stat.isFile()) return { fullPath, stat, pathname: decoded };
  } catch {
    return null;
  }
  return null;
}

export const server = http.createServer((req, res) => {
  const pathname = (req.url || '/').split('?')[0];

  if (pathname === '/healthz' && (req.method === 'GET' || req.method === 'HEAD')) {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(req.method === 'HEAD' ? undefined : 'ok');
    return;
  }

  const proxyRoute = matchProxyRoute(req.url);
  if (proxyRoute) {
    proxyHttpRequest(req, res, proxyRoute.target);
    return;
  }

  if (req.method !== 'GET' && req.method !== 'HEAD') {
    res.writeHead(405, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Method Not Allowed');
    return;
  }

  if (req.method === 'GET') {
    const toggle = parseVariantToggleRedirect(req.url);
    if (toggle) {
      res.writeHead(302, {
        Location: toggle.location,
        'Set-Cookie': buildVariantCookieHeader(toggle.variant, isHttpsRequest(req)),
        'Cache-Control': 'no-store',
        Vary: 'Cookie',
      });
      res.end();
      return;
    }
  }

  const variant = selectUiVariant(req);
  const activeDistDir = variant === 'legacy' ? LEGACY_DIST_DIR : DIST_DIR;
  const activeIndexPath = variant === 'legacy' ? legacyIndexTemplatePath : indexTemplatePath;
  const activeIndexBuffer = variant === 'legacy' && legacyIndexHtmlBuffer ? legacyIndexHtmlBuffer : indexHtmlBuffer;

  let staticFile = resolveStaticFile(req.url, activeDistDir, variant !== 'legacy');
  if (!staticFile && HAS_LEGACY && isNormalizedAssetPath(req.url)) {
    const alternateDistDir = variant === 'legacy' ? DIST_DIR : LEGACY_DIST_DIR;
    staticFile = resolveStaticFile(req.url, alternateDistDir, variant === 'legacy');
  }
  if (staticFile && staticFile.fullPath !== activeIndexPath) {
    const ext = path.extname(staticFile.fullPath).toLowerCase();
    const contentType = MIME_TYPES[ext] || 'application/octet-stream';
    const isImmutable =
      staticFile.pathname.startsWith('/assets/') || staticFile.pathname.startsWith('/fonts/');
    res.writeHead(200, {
      'Content-Type': contentType,
      'Content-Length': staticFile.stat.size,
      'Cache-Control': isImmutable ? 'public, max-age=31536000, immutable' : 'no-cache',
      ...(HAS_LEGACY && !isImmutable ? { Vary: 'Cookie' } : {}),
    });
    if (req.method === 'HEAD') {
      res.end();
      return;
    }
    const stream = fs.createReadStream(staticFile.fullPath);
    stream.on('error', () => {
      if (!res.destroyed) res.destroy();
    });
    stream.pipe(res);
    return;
  }

  // SPA fallback to index.html with runtime configuration.
  res.writeHead(200, {
    'Content-Type': 'text/html; charset=utf-8',
    'Content-Length': activeIndexBuffer.length,
    'Cache-Control': 'no-store',
    ...(HAS_LEGACY ? { Vary: 'Cookie' } : {}),
  });
  res.end(req.method === 'HEAD' ? undefined : activeIndexBuffer);
});

server.on('upgrade', (req, socket, head) => {
  socket.on('error', () => {
    if (!socket.destroyed) socket.destroy();
  });
  const proxyRoute = matchProxyRoute(req.url);
  if (!proxyRoute || !proxyRoute.ws) {
    socket.end('HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
    return;
  }
  proxyUpgradeRequest(req, socket, head, proxyRoute.target);
});

server.requestTimeout = 0;
server.headersTimeout = 60_000;

server.listen(PORT, HOSTNAME, () => {
  console.log(`space-ui listening on http://${HOSTNAME}:${server.address().port}`);
});

function shutdown() {
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5_000).unref();
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

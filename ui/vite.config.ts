import { fileURLToPath, URL } from 'node:url';
import { defineConfig, type Plugin } from 'vite';
import react from '@vitejs/plugin-react';

const apiUrl = process.env.NEXT_PUBLIC_API_URL || 'http://localhost:8080';
const adminApiUrl = process.env.NEXT_PUBLIC_ADMIN_API_URL || apiUrl;
const dataPlaneUrl = process.env.NEXT_PUBLIC_DATA_PLANE_URL || 'http://localhost:8090';
const PROXY_TIMEOUT_MS = 600_000;

function parseDashboardUrl(value: string | undefined): string | null {
  const configuredUrl = value?.trim();
  if (!configuredUrl || !URL.canParse(configuredUrl)) return null;
  const url = new URL(configuredUrl);
  if (url.protocol !== 'https:' || url.username || url.password) return null;
  return url.href;
}

function configuredLink(name: string, hides: string): string | null {
  const configured = process.env[name];
  const url = parseDashboardUrl(configured);
  if (configured?.trim() && !url) {
    console.warn(`${name} must be an HTTPS URL without credentials; hiding ${hides}`);
  }
  return url;
}

function spaceUiDevPlugin(): Plugin {
  return {
    name: 'space-ui-dev',
    configureServer(server) {
      server.middlewares.use('/healthz', (req, res, next) => {
        if (req.url && req.url !== '/' && !req.url.startsWith('?')) {
          next();
          return;
        }
        res.statusCode = 200;
        res.setHeader('Content-Type', 'text/plain; charset=utf-8');
        res.end('ok');
      });
    },
    transformIndexHtml(html, ctx) {
      if (!ctx.server) return html;
      const config = {
        datadogDashboardUrl: configuredLink('SPACE_UI_DATADOG_DASHBOARD_URL', 'the dashboard link'),
        datadogLogsUrl: configuredLink('SPACE_UI_DATADOG_LOGS_URL', 'the logs link'),
      };
      const serialized = JSON.stringify(config).replace(/</g, '\\u003c');
      return html.replace(
        '<!--__SPACE_UI_CONFIG__-->',
        `<script>window.__SPACE_UI_CONFIG__=${serialized};</script>`,
      );
    },
  };
}

export default defineConfig({
  plugins: [react(), spaceUiDevPlugin()],
  resolve: {
    alias: {
      '@': fileURLToPath(new URL('./src', import.meta.url)),
    },
  },
  server: {
    port: 3000,
    proxy: {
      '/api': {
        target: apiUrl,
        changeOrigin: true,
        timeout: PROXY_TIMEOUT_MS,
        proxyTimeout: PROXY_TIMEOUT_MS,
      },
      '/auth': {
        target: apiUrl,
        changeOrigin: true,
        timeout: PROXY_TIMEOUT_MS,
        proxyTimeout: PROXY_TIMEOUT_MS,
      },
      '/admin': {
        target: adminApiUrl,
        changeOrigin: true,
        timeout: PROXY_TIMEOUT_MS,
        proxyTimeout: PROXY_TIMEOUT_MS,
      },
      '/v1/sessions': {
        target: dataPlaneUrl,
        changeOrigin: true,
        ws: true,
        timeout: PROXY_TIMEOUT_MS,
        proxyTimeout: PROXY_TIMEOUT_MS,
      },
    },
  },
});

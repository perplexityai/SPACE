import { fileURLToPath, URL } from 'node:url';
import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

// Builds the frozen pre-redesign admin console into `ui/dist/_legacy` so
// `ui/server.js` can serve either the new UI (`dist/`) or the classic UI
// (`dist/_legacy/`) on the same origin via the `space_ui` cookie.
export default defineConfig({
  root: fileURLToPath(new URL('.', import.meta.url)),
  plugins: [react()],
  resolve: {
    alias: {
      '@': fileURLToPath(new URL('./src', import.meta.url)),
    },
  },
  build: {
    outDir: fileURLToPath(new URL('../dist/_legacy', import.meta.url)),
    emptyOutDir: true,
  },
});

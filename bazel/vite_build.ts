import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';

interface ViteModule {
  build: (inlineConfig?: {
    build?: { outDir?: string; emptyOutDir?: boolean };
  }) => Promise<unknown>;
}

const outDir: string = process.argv[2] ?? 'dist';

// Materialize index.html as a regular file inside the sandbox cwd if it is a
// symlink, so Vite 8 / Rolldown resolves it relative to config.root.
const indexPath: string = path.resolve('index.html');
if (fs.lstatSync(indexPath).isSymbolicLink()) {
  const indexContents: Buffer = fs.readFileSync(indexPath);
  fs.unlinkSync(indexPath);
  fs.writeFileSync(indexPath, indexContents);
}

const require = createRequire(indexPath);
const viteEntry: string = require.resolve('vite');
const vite = (await import(pathToFileURL(viteEntry).href)) as ViteModule;
await vite.build({ build: { outDir: path.resolve(outDir), emptyOutDir: true } });

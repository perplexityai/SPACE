import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';

// Materialize index.html as a regular file inside the sandbox cwd so Vite 8 /
// Rolldown does not canonicalize a Bazel sandbox symlink outside config.root.
const indexPath = path.resolve('index.html');
const indexContents = fs.readFileSync(indexPath);
fs.unlinkSync(indexPath);
fs.writeFileSync(indexPath, indexContents);

const require = createRequire(path.resolve('package.json'));
const viteEntry = require.resolve('vite');
const { build } = await import(pathToFileURL(viteEntry).href);
await build();

// Copy the exported graph contract into public/ so Vite serves it at /data/graph.v1.json.
// Cross-platform (no shell commands). Produce the source file first with:
//   uv run python -m src.export_web_graph
import { copyFileSync, existsSync, mkdirSync, statSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const src = resolve(here, '../../data/processed/web/graph.v1.json');
const dest = resolve(here, '../public/data/graph.v1.json');

if (!existsSync(src)) {
  console.error(`Missing ${src}\nRun from the repo root: uv run python -m src.export_web_graph`);
  process.exit(1);
}
mkdirSync(dirname(dest), { recursive: true });
copyFileSync(src, dest);
console.log(`Copied graph (${(statSync(dest).size / 1e6).toFixed(2)} MB) -> ${dest}`);

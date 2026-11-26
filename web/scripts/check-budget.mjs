// Fails (exit 1) if the production build grows past its budgets. Run after `npm run build`.
// Sizes are gzip, which is roughly what CloudFront sends (brotli is a little smaller).
import { readdirSync, readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gzipSync } from 'node:zlib';

const KB = 1024;
const BUDGETS = {
  entry: 100 * KB, // JS needed for first paint (index-*.js)
  chunk: 80 * KB, // any lazy chunk (the graph view is the largest)
  css: 15 * KB,
  totalJs: 180 * KB,
};

const assets = resolve(dirname(fileURLToPath(import.meta.url)), '../dist/assets');
const files = readdirSync(assets).map((name) => ({
  name,
  gzip: gzipSync(readFileSync(join(assets, name)), { level: 9 }).length,
}));

const rows = [];
const check = (label, size, budget) => {
  rows.push({ label, size, budget, ok: size <= budget });
};
const js = files.filter((f) => f.name.endsWith('.js'));
for (const f of js) {
  check(f.name, f.gzip, f.name.startsWith('index-') ? BUDGETS.entry : BUDGETS.chunk);
}
for (const f of files.filter((f) => f.name.endsWith('.css'))) check(f.name, f.gzip, BUDGETS.css);
check(
  'all JS',
  js.reduce((sum, f) => sum + f.gzip, 0),
  BUDGETS.totalJs,
);

const kb = (n) => `${(n / KB).toFixed(1)} KB`.padStart(9);
for (const r of rows) {
  console.log(`${r.ok ? 'ok  ' : 'OVER'} ${r.label.padEnd(36)} ${kb(r.size)} / ${kb(r.budget)}`);
}
if (rows.some((r) => !r.ok)) {
  console.error('\nBundle budget exceeded. Inspect what grew before raising a budget.');
  process.exit(1);
}

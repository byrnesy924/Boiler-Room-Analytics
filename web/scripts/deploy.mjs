// Uploads the production build (dist/) to the site bucket and refreshes CloudFront.
// Needs SITE_BUCKET and DISTRIBUTION_ID (Terraform outputs) and AWS credentials: the GitHub
// deploy role in CI, or your own profile locally. Run `npm run build` first.
//
// Order matters: hashed assets first, index.html last, so a visitor never gets an index.html
// that points at files not uploaded yet. Old assets are kept (no --delete): a tab opened before
// the deploy may still lazy-load the chunks its index.html named.
import { existsSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { aws, env } from './aws.mjs';

const bucket = env('SITE_BUCKET');
const distribution = env('DISTRIBUTION_ID');
const dist = resolve(dirname(fileURLToPath(import.meta.url)), '../dist');
if (!existsSync(resolve(dist, 'index.html'))) {
  console.error('No dist/index.html: run `npm run build` first.');
  process.exit(1);
}

// 1. Hashed assets: content never changes under a name, so cache for a year.
aws(
  's3',
  'sync',
  `${dist}/assets`,
  `s3://${bucket}/assets`,
  '--cache-control',
  'public,max-age=31536000,immutable',
  '--no-progress',
);

// 2. Any other unhashed files (favicons etc.); graph data is published separately.
aws(
  's3',
  'sync',
  dist,
  `s3://${bucket}`,
  '--exclude',
  'assets/*',
  '--exclude',
  'data/*',
  '--exclude',
  'index.html',
  '--cache-control',
  'public,max-age=3600',
  '--no-progress',
);

// 3. The entry page: always revalidated, so visitors get the new version straight away.
aws(
  's3',
  'cp',
  `${dist}/index.html`,
  `s3://${bucket}/index.html`,
  '--cache-control',
  'no-cache',
  '--content-type',
  'text/html;charset=utf-8',
);

// 4. Drop CloudFront's cached copy of the entry page (assets have new names, so need none).
aws(
  'cloudfront',
  'create-invalidation',
  '--distribution-id',
  distribution,
  '--paths',
  '/index.html',
  '/',
);

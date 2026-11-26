// Interim graph publishing: uploads public/data/graph.v1.json (from `npm run data:sync`) to the
// site at /data/graph.v1.json, cached for 5 minutes. Run locally with your own AWS profile; the
// CI deploy role is not allowed to touch data/.
// Replaced by the back end's versioned publishing (graph/v1/<graphVersion>.json + latest.json;
// docs/backend_deisgn.md, "Publishing a new graph").
import { existsSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { aws, env } from './aws.mjs';

const bucket = env('SITE_BUCKET');
const distribution = env('DISTRIBUTION_ID');
const file = resolve(dirname(fileURLToPath(import.meta.url)), '../public/data/graph.v1.json');
if (!existsSync(file)) {
  console.error('No public/data/graph.v1.json: run `npm run data:sync` first.');
  process.exit(1);
}

aws(
  's3',
  'cp',
  file,
  `s3://${bucket}/data/graph.v1.json`,
  '--cache-control',
  'public,max-age=300',
  '--content-type',
  'application/json',
);
aws('cloudfront', 'create-invalidation', '--distribution-id', distribution, '--paths', '/data/*');

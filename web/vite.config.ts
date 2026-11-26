import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vitest/config';
import security from './security/headers.json' with { type: 'json' };

// The production security headers (also applied by CloudFront, infra/web) on `vite preview`, so
// the CSP e2e test checks the real build under the real policy. Not on the dev server: its hot
// reload injects inline scripts that this CSP rightly blocks.
const csp = Object.entries(security.contentSecurityPolicy)
  .map(([name, values]) => `${name} ${values.join(' ')}`)
  .join('; ');
const previewHeaders = {
  'Content-Security-Policy': csp,
  'X-Content-Type-Options': 'nosniff',
  'X-Frame-Options': 'DENY',
  'Referrer-Policy': security.referrerPolicy,
  'Permissions-Policy': security.permissionsPolicy,
};

// Sigma + graphology are split into their own chunk automatically, because GraphCanvas is
// loaded with a dynamic import() (React.lazy). The page shell paints before they download.
export default defineConfig({
  plugins: [react(), tailwindcss()],
  build: { target: 'es2022' },
  preview: { headers: previewHeaders },
  test: { environment: 'node', include: ['src/**/*.test.ts'] },
});

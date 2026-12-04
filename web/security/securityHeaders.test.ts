import { describe, expect, it } from 'vitest';
import { contentSecurityPolicy, headersFile } from './securityHeaders';

describe('headersFile (Cloudflare _headers)', () => {
  const file = headersFile();

  it('applies the CSP and HSTS to every path', () => {
    expect(file).toContain(`/*\n  Content-Security-Policy: ${contentSecurityPolicy}\n`);
    expect(file).toContain('  Strict-Transport-Security: max-age=63072000; includeSubDomains\n');
  });

  it('keeps the pre-launch site out of search results', () => {
    expect(file).toContain('  X-Robots-Tag: noindex, nofollow\n');
  });

  it('caches hashed assets for a year', () => {
    expect(file).toContain('/assets/*\n  Cache-Control: public, max-age=31536000, immutable\n');
  });

  it('keeps the CSP strict', () => {
    expect(contentSecurityPolicy).toContain("script-src 'self'");
    expect(contentSecurityPolicy).not.toContain('unsafe-inline');
  });
});

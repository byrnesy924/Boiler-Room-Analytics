import { describe, expect, it } from 'vitest';
import { samplePayload } from '../testing/sampleGraph';
import { GraphLoadError } from './errors';
import { createStaticFileSource } from './staticFileSource';

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });

async function loadWith(respond: () => Promise<Response>) {
  const source = createStaticFileSource('/data/graph.v1.json', respond);
  return source.load(new AbortController().signal);
}

async function errorKind(respond: () => Promise<Response>) {
  const err: unknown = await loadWith(respond).catch((e: unknown) => e);
  expect(err).toBeInstanceOf(GraphLoadError);
  return (err as GraphLoadError).kind;
}

describe('createStaticFileSource', () => {
  it('returns the validated payload', async () => {
    await expect(loadWith(async () => json(samplePayload()))).resolves.toEqual(samplePayload());
  });

  it('maps each failure to a kind', async () => {
    expect(await errorKind(() => Promise.reject(new TypeError('Failed to fetch')))).toBe('network');
    expect(await errorKind(async () => json({}, 404))).toBe('http');
    expect(
      await errorKind(
        async () => new Response('<!doctype html>', { headers: { 'content-type': 'text/html' } }),
      ),
    ).toBe('http');
    expect(
      await errorKind(
        async () => new Response('{oops', { headers: { 'content-type': 'application/json' } }),
      ),
    ).toBe('parse');
    expect(await errorKind(async () => json({ schemaVersion: 99 }))).toBe('version');
  });

  it('rethrows the abort itself rather than reporting a network error', async () => {
    const controller = new AbortController();
    controller.abort();
    const source = createStaticFileSource('/x', () =>
      Promise.reject(new DOMException('Aborted', 'AbortError')),
    );
    const err: unknown = await source.load(controller.signal).catch((e: unknown) => e);
    expect(err).not.toBeInstanceOf(GraphLoadError);
  });
});

import { describe, expect, it } from 'vitest';
import { samplePayload } from '../testing/sampleGraph';
import { parseGraphPayload } from './contract';
import { GraphLoadError } from './errors';

function kindOf(fn: () => unknown): string | undefined {
  try {
    fn();
  } catch (err) {
    return err instanceof GraphLoadError ? err.kind : 'not-a-GraphLoadError';
  }
  return undefined;
}

describe('parseGraphPayload', () => {
  it('accepts a valid payload unchanged', () => {
    const payload = samplePayload();
    expect(parseGraphPayload(payload)).toEqual(payload);
  });

  it.each([null, 'text', {}, { ...samplePayload(), schemaVersion: 2 }])(
    'reports a version error for %j',
    (json) => expect(kindOf(() => parseGraphPayload(json))).toBe('version'),
  );

  it('reports a schema error for a missing field, with its path', () => {
    const payload: Record<string, unknown> = samplePayload();
    delete payload.edges;
    expect(() => parseGraphPayload(payload)).toThrow(/edges/);
    expect(kindOf(() => parseGraphPayload(payload))).toBe('schema');
  });

  it('rejects unknown edge types and non-integer weights', () => {
    const badType = samplePayload();
    Object.assign(badType.edges[0]!, { type: 'sampled' });
    expect(kindOf(() => parseGraphPayload(badType))).toBe('schema');

    const badWeight = samplePayload();
    badWeight.edges[0]!.weight = 1.5;
    expect(kindOf(() => parseGraphPayload(badWeight))).toBe('schema');
  });

  it('rejects non-finite coordinates', () => {
    const payload = samplePayload();
    payload.nodes[0]!.x = Number.NaN;
    expect(kindOf(() => parseGraphPayload(payload))).toBe('schema');
  });
});

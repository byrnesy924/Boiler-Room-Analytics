import { describe, expect, it } from 'vitest';
// Golden file written by the Python exporter's tests (tests/test_export_web_graph.py).
import exporterSample from '../../../docs/contract/graph.v1.sample.json';
import { samplePayload } from '../testing/sampleGraph';
import { EDGE_TYPE_NAMES, parseGraphPayload, SCHEMA_VERSION } from './contract';
import { GraphLoadError } from './errors';

describe('shared contract sample (cross-language test, contract part 4)', () => {
  it("accepts the Python exporter's output", () => {
    const parsed = parseGraphPayload(exporterSample);
    expect(parsed.schemaVersion).toBe(SCHEMA_VERSION);
    expect(parsed.graphVersion).toBe(exporterSample.graphVersion);
  });

  it('agrees on the edge types', () => {
    const types = new Set(exporterSample.edges.map((e) => e.type));
    expect([...types].sort()).toEqual([...EDGE_TYPE_NAMES].sort());
  });
});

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

  it('falls back to generatedAt for files exported before graphVersion (tolerant reader)', () => {
    const old: Partial<ReturnType<typeof samplePayload>> = samplePayload();
    delete old.graphVersion;
    expect(parseGraphPayload(old).graphVersion).toBe(old.generatedAt);
  });

  it('rejects an empty graphVersion', () => {
    expect(kindOf(() => parseGraphPayload({ ...samplePayload(), graphVersion: '' }))).toBe(
      'schema',
    );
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

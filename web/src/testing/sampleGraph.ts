import type { GraphPayload } from '../datasource/contract';

/** Small valid contract-v1 payload. Returns a fresh copy so tests can mutate it. */
export function samplePayload(): GraphPayload {
  const node = (id: string, community: number, degree: number, x: number, y: number) => ({
    id,
    label: id,
    x,
    y,
    size: 1 + 2 * Math.log1p(degree),
    community,
    communitySize: 2,
    degree,
  });
  return {
    schemaVersion: 1,
    graphVersion: '20261121T000000Z-0123abcd',
    generatedAt: '2026-11-21T00:00:00Z',
    source: 'test',
    stats: { nodes: 4, edges: 4, communities: 2 },
    nodes: [
      node('Ben UFO', 0, 4, -1000, 0),
      node('Joy Orbison', 0, 3, -500, 200),
      node('Skream', 1, 2, 500, -200),
      node('Björk', 1, 1, 1000, 0),
    ],
    edges: [
      { source: 'Ben UFO', target: 'Joy Orbison', type: 'played', weight: 2 },
      { source: 'Ben UFO', target: 'Joy Orbison', type: 'collab', weight: 1 },
      { source: 'Joy Orbison', target: 'Skream', type: 'remixed', weight: 1 },
      { source: 'Björk', target: 'Skream', type: 'b2b', weight: 1 },
    ],
  };
}

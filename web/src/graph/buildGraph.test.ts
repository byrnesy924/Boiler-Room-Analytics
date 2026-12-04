import { describe, expect, it } from 'vitest';
import { GraphLoadError } from '../datasource/errors';
import { samplePayload } from '../testing/sampleGraph';
import { buildGraph, edgeKey } from './buildGraph';

describe('buildGraph', () => {
  it('copies every node and edge', () => {
    const graph = buildGraph(samplePayload());
    expect(graph.order).toBe(4);
    expect(graph.size).toBe(4);
    expect(graph.getNodeAttributes('Björk')).toMatchObject({
      label: 'Björk',
      x: 1000,
      community: 1,
    });
  });

  it('makes played/remixed directed and collab/b2b undirected', () => {
    const graph = buildGraph(samplePayload());
    expect(graph.directedSize).toBe(2);
    expect(graph.undirectedSize).toBe(2);
    expect(
      graph.isDirected(edgeKey({ type: 'played', source: 'Ben UFO', target: 'Joy Orbison' })),
    ).toBe(true);
    expect(graph.isUndirected(edgeKey({ type: 'b2b', source: 'Björk', target: 'Skream' }))).toBe(
      true,
    );
  });

  it('keeps parallel edges of different types separate', () => {
    const graph = buildGraph(samplePayload());
    const kinds = graph
      .edges('Ben UFO', 'Joy Orbison')
      .map((e) => graph.getEdgeAttribute(e, 'kind'));
    expect(kinds.sort()).toEqual(['collab', 'played']);
  });

  it('rejects dangling edges and duplicate nodes as schema errors', () => {
    const dangling = samplePayload();
    dangling.edges.push({ source: 'Ben UFO', target: 'Nobody', type: 'played', weight: 1 });
    expect(() => buildGraph(dangling)).toThrow(GraphLoadError);

    const duplicate = samplePayload();
    duplicate.nodes.push({ ...duplicate.nodes[0]! });
    expect(() => buildGraph(duplicate)).toThrow(/Duplicate node/);
  });
});

import { describe, expect, it } from 'vitest';
import { samplePayload } from '../testing/sampleGraph';
import { buildGraph, edgeKey } from './buildGraph';
import { NO_FILTER, edgeTypeCounts, filteredNodes, isFilterActive } from './filters';
import { viewReducers } from './highlight';
import { computeBundles } from './islands';
import { pathSteps, shortestPath } from './paths';

// Sample: Ben UFO -played x2-> Joy Orbison, Ben UFO -collab- Joy Orbison (community 0);
// Joy Orbison -remixed-> Skream; Björk -b2b- Skream (community 1).
const graph = buildGraph(samplePayload());
const played = edgeKey({ type: 'played', source: 'Ben UFO', target: 'Joy Orbison' });
const remixed = edgeKey({ type: 'remixed', source: 'Joy Orbison', target: 'Skream' });
const b2b = edgeKey({ type: 'b2b', source: 'Björk', target: 'Skream' });
const attrs = (edge: string) => graph.getEdgeAttributes(edge);
const nodeAttrs = (node: string) => graph.getNodeAttributes(node);

describe('link filter', () => {
  it('is off by default and shows everyone', () => {
    expect(isFilterActive(NO_FILTER)).toBe(false);
    expect(filteredNodes(graph, NO_FILTER)).toBeNull();
  });

  it('by type: keeps only artists with a link of that type', () => {
    const onlyB2b = { types: new Set(['b2b'] as const), minWeight: 1 };
    expect(filteredNodes(graph, onlyB2b)).toEqual(new Set(['Björk', 'Skream']));
  });

  it('by repeats: keeps only links that happened often enough', () => {
    expect(filteredNodes(graph, { ...NO_FILTER, minWeight: 2 })).toEqual(
      new Set(['Ben UFO', 'Joy Orbison']),
    );
  });

  it('hides failing links and artists left without one', () => {
    const filter = { ...NO_FILTER, minWeight: 2 };
    const { nodeReducer, edgeReducer } = viewReducers(graph, {
      filter,
      visibleNodes: filteredNodes(graph, filter),
    });
    expect(edgeReducer(played, attrs(played)).hidden).toBeFalsy();
    expect(edgeReducer(remixed, attrs(remixed)).hidden).toBe(true);
    expect(nodeReducer('Skream', nodeAttrs('Skream')).hidden).toBe(true);
    expect(nodeReducer('Ben UFO', nodeAttrs('Ben UFO')).hidden).toBeFalsy();
  });

  it('counts links by type and filters island-to-island links', () => {
    expect(edgeTypeCounts(graph)).toEqual({ played: 1, remixed: 1, collab: 1, b2b: 1 });
    expect(computeBundles(graph)).toHaveLength(1);
    expect(computeBundles(graph, 40, { types: new Set(['b2b'] as const), minWeight: 1 })).toEqual(
      [],
    );
  });
});

describe('island focus', () => {
  const { nodeReducer, edgeReducer } = viewReducers(graph, { island: 1 });

  it('dims artists outside the island and draws only links inside it', () => {
    expect(nodeReducer('Ben UFO', nodeAttrs('Ben UFO')).label).toBeNull();
    expect(nodeReducer('Skream', nodeAttrs('Skream')).label).toBe('Skream');
    expect(edgeReducer(b2b, attrs(b2b)).hidden).toBeFalsy();
    expect(edgeReducer(remixed, attrs(remixed)).hidden).toBe(true);
    expect(edgeReducer(played, attrs(played)).hidden).toBe(true);
  });
});

describe('path between two artists', () => {
  it('finds the fewest-links path, ignoring direction', () => {
    const path = shortestPath(graph, 'Ben UFO', 'Björk');
    expect(path?.nodes).toEqual(['Ben UFO', 'Joy Orbison', 'Skream', 'Björk']);
    // Both links between Ben UFO and Joy Orbison are part of it.
    expect(path?.edges.size).toBe(4);
  });

  it('describes each step by its strongest link, in the walking direction', () => {
    const forwards = shortestPath(graph, 'Ben UFO', 'Björk');
    const backwards = shortestPath(graph, 'Skream', 'Ben UFO');
    if (forwards === null || backwards === null) throw new Error('expected paths');
    expect(pathSteps(graph, forwards).map((s) => s.relation)).toEqual([
      'played',
      'remixed',
      'played back to back with',
    ]);
    expect(pathSteps(graph, backwards).map((s) => s.relation)).toEqual([
      'was remixed by',
      'was played by',
    ]);
  });

  it('respects the filter, and says when there is no path', () => {
    const noRemixes = { ...NO_FILTER, types: new Set(['played', 'collab', 'b2b'] as const) };
    expect(shortestPath(graph, 'Ben UFO', 'Björk', noRemixes)).toBeNull();
    expect(shortestPath(graph, 'Ben UFO', 'Nobody')).toBeNull();
    expect(shortestPath(graph, 'Ben UFO', 'Ben UFO')?.nodes).toEqual(['Ben UFO']);
  });

  it('draws only the path, over a selection', () => {
    const path = shortestPath(graph, 'Joy Orbison', 'Skream');
    const { nodeReducer, edgeReducer } = viewReducers(graph, {
      path,
      selectedId: 'Joy Orbison',
    });
    expect(edgeReducer(remixed, attrs(remixed))).toMatchObject({ hidden: false, type: 'arrow' });
    expect(edgeReducer(played, attrs(played)).hidden).toBe(true);
    expect(nodeReducer('Skream', nodeAttrs('Skream')).forceLabel).toBe(true);
    expect(nodeReducer('Ben UFO', nodeAttrs('Ben UFO')).label).toBeNull();
  });
});

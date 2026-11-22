import { describe, expect, it } from 'vitest';
import { samplePayload } from '../testing/sampleGraph';
import { readNodeParam, withNodeParam } from '../state/url';
import { buildGraph, edgeKey } from './buildGraph';
import { pickCrossEdges, rankCrossEdges, salience } from './crossEdges';
import { neighbourhoodBox, ratioToFit } from './focus';
import { computeBundles, computeIslands } from './islands';
import { placeLabels } from './labelPlacement';
import { FORCE_LABEL_MAX_NEIGHBOURS, selectionReducers } from './highlight';
import { neighbourGroups } from './neighbours';
import { createSearchIndex, normalise, searchNodes } from './search';
import { DIMMED_NODE_COLOUR } from './style';

const graph = buildGraph(samplePayload());

describe('search', () => {
  const index = createSearchIndex(graph);
  const ids = (q: string) => searchNodes(index, q).map((e) => e.id);

  it('ignores case and accents', () => {
    expect(normalise('  Björk ')).toBe('bjork');
    expect(ids('BJORK')).toEqual(['Björk']);
  });

  it('ranks exact, then prefix, then word-start, then substring', () => {
    const custom = [
      { id: 'sub', label: 'Isobel', key: 'isobel', degree: 9 },
      { id: 'word', label: 'Big Obe', key: 'big obe', degree: 8 },
      { id: 'prefix', label: 'Obelisk', key: 'obelisk', degree: 1 },
      { id: 'exact', label: 'Obe', key: 'obe', degree: 0 },
    ];
    expect(searchNodes(custom, 'obe').map((e) => e.id)).toEqual(['exact', 'prefix', 'word', 'sub']);
  });

  it('lists the most connected artists for an empty query, limited', () => {
    expect(searchNodes(index, '', 2).map((e) => e.id)).toEqual(['Ben UFO', 'Joy Orbison']);
    expect(ids('zzz')).toEqual([]);
  });
});

describe('neighbourGroups', () => {
  it('groups by relation using direction', () => {
    const groups = Object.fromEntries(
      neighbourGroups(graph, 'Joy Orbison').map((g) => [g.relation, g.items.map((i) => i.id)]),
    );
    expect(groups).toEqual({
      playedBy: ['Ben UFO'],
      remixed: ['Skream'],
      collab: ['Ben UFO'],
    });
    expect(neighbourGroups(graph, 'Skream').map((g) => g.label)).toEqual([
      'Remixed by',
      'Back to back with',
    ]);
  });

  it('sorts by weight, then name', () => {
    const g = buildGraph({
      ...samplePayload(),
      edges: [
        { source: 'Ben UFO', target: 'Skream', type: 'played', weight: 1 },
        { source: 'Ben UFO', target: 'Björk', type: 'played', weight: 1 },
        { source: 'Ben UFO', target: 'Joy Orbison', type: 'played', weight: 5 },
      ],
    });
    expect(neighbourGroups(g, 'Ben UFO')[0]!.items.map((i) => i.id)).toEqual([
      'Joy Orbison',
      'Björk',
      'Skream',
    ]);
  });
});

describe('selectionReducers', () => {
  const attrs = (id: string) => graph.getNodeAttributes(id);

  it('passes everything through with no selection', () => {
    const { nodeReducer } = selectionReducers(graph, null);
    expect(nodeReducer('Skream', attrs('Skream'))).toEqual(attrs('Skream'));
  });

  it('highlights the selection and neighbours, dims the rest', () => {
    const { nodeReducer, edgeReducer } = selectionReducers(graph, 'Ben UFO');
    expect(nodeReducer('Ben UFO', attrs('Ben UFO'))).toMatchObject({ highlighted: true });
    expect(nodeReducer('Joy Orbison', attrs('Joy Orbison'))).toMatchObject({
      forceLabel: true,
      color: attrs('Joy Orbison').color,
    });
    expect(nodeReducer('Björk', attrs('Björk'))).toMatchObject({
      color: DIMMED_NODE_COLOUR,
      label: null,
    });

    const played = edgeKey({ type: 'played', source: 'Ben UFO', target: 'Joy Orbison' });
    const collab = edgeKey({ type: 'collab', source: 'Ben UFO', target: 'Joy Orbison' });
    const b2b = edgeKey({ type: 'b2b', source: 'Björk', target: 'Skream' });
    expect(edgeReducer(played, graph.getEdgeAttributes(played))).toMatchObject({ type: 'arrow' });
    expect(edgeReducer(collab, graph.getEdgeAttributes(collab))).toMatchObject({ type: 'line' });
    expect(edgeReducer(b2b, graph.getEdgeAttributes(b2b))).toMatchObject({ hidden: true });
  });

  it('stops forcing labels for hubs', () => {
    const payload = samplePayload();
    for (let i = 0; i <= FORCE_LABEL_MAX_NEIGHBOURS; i++) {
      payload.nodes.push({ ...payload.nodes[3]!, id: `n${i}`, label: `n${i}` });
      payload.edges.push({ source: 'Skream', target: `n${i}`, type: 'played', weight: 1 });
    }
    const hub = buildGraph(payload);
    const { nodeReducer } = selectionReducers(hub, 'Skream');
    expect(nodeReducer('n0', hub.getNodeAttributes('n0'))).toMatchObject({ forceLabel: false });
  });
});

describe('url', () => {
  it('reads and writes the node parameter, keeping others', () => {
    expect(readNodeParam('?node=Bj%C3%B6rk')).toBe('Björk');
    expect(readNodeParam('?node=')).toBeNull();
    expect(withNodeParam('http://x/app/?a=1#h', 'Ben UFO')).toBe('/app/?a=1&node=Ben+UFO#h');
    expect(withNodeParam('http://x/?node=A&a=1', null)).toBe('/?a=1');
  });
});

describe('focus', () => {
  it('boxes the artist and same-community neighbours only, with radii', () => {
    // Ben UFO (community 0) neighbours: Joy Orbison (0). Skream/Björk are community 1.
    const box = neighbourhoodBox(graph, 'Ben UFO');
    const ben = graph.getNodeAttributes('Ben UFO');
    const joy = graph.getNodeAttributes('Joy Orbison');
    expect(box.minX).toBeCloseTo(ben.x - ben.size);
    expect(box.maxX).toBeCloseTo(joy.x + joy.size);
  });

  it('zooms in to fit, never out, and not past the floor', () => {
    expect(ratioToFit(100, 800, 1)).toBeCloseTo(0.25); // 100px should become 400px
    expect(ratioToFit(2000, 800, 0.5)).toBe(0.5); // already too big: keep the current zoom
    expect(ratioToFit(0.001, 800, 1)).toBe(0.01);
    expect(ratioToFit(0, 800, 0.7)).toBe(0.7);
  });
});

describe('cross-community edge level of detail', () => {
  // In the sample, Joy Orbison (community 0) -> Skream (community 1) is the only cross edge.
  const cross = edgeKey({ type: 'remixed', source: 'Joy Orbison', target: 'Skream' });
  const inside = edgeKey({ type: 'played', source: 'Ben UFO', target: 'Joy Orbison' });
  const hidden = (vis: Parameters<typeof selectionReducers>[2], edge: string) =>
    selectionReducers(graph, null, vis).edgeReducer(edge, graph.getEdgeAttributes(edge)).hidden ===
    true;

  it('hides cross edges when zoomed out, keeps island edges', () => {
    expect(hidden('none', cross)).toBe(true);
    expect(hidden('none', inside)).toBe(false);
    expect(hidden('all', cross)).toBe(false);
  });

  it('shows exactly the picked cross edges', () => {
    expect(hidden(new Set([cross]), cross)).toBe(false);
    expect(hidden(new Set<string>(), cross)).toBe(true);
    expect(hidden(new Set<string>(), inside)).toBe(false);
  });
});

describe('cross-edge picking', () => {
  it('scores specific links above hub links', () => {
    expect(salience(1, 1, 1)).toBe(1);
    expect(salience(1, 100, 1)).toBeCloseTo(0.1);
    expect(salience(2, 4, 4)).toBeCloseTo(0.5);
  });

  // Hub H (community 0) links to six artists in community 1; L1-L2 is a rare, specific link.
  const payload = samplePayload();
  payload.nodes = [];
  payload.edges = [];
  const node = (id: string, community: number, degree: number) =>
    payload.nodes.push({ ...samplePayload().nodes[0]!, id, label: id, community, degree });
  node('H', 0, 60);
  node('L1', 0, 1);
  for (let i = 0; i < 6; i++) {
    node(`T${i}`, 1, 2);
    payload.edges.push({ source: 'H', target: `T${i}`, type: 'played', weight: 1 });
  }
  node('L2', 1, 1);
  payload.edges.push({ source: 'L1', target: 'L2', type: 'played', weight: 1 });
  const g = buildGraph(payload);
  const ranked = rankCrossEdges(g);

  it('keeps each on-screen node to its top few', () => {
    expect(pickCrossEdges(ranked, ['H'], 3).size).toBe(3);
    expect(pickCrossEdges(ranked, ['H', 'L1'], 3).size).toBe(4);
  });

  it('applies the overall cap by salience', () => {
    const picked = pickCrossEdges(ranked, ['H', 'L1'], 3, 1);
    expect([...picked]).toEqual([edgeKey({ type: 'played', source: 'L1', target: 'L2' })]);
  });
});

describe('islands and bundles', () => {
  it('summarises each community, largest first, with top artists', () => {
    const islands = computeIslands(graph, 1);
    expect(islands.map((i) => [i.community, i.size, i.topArtists])).toEqual([
      [0, 2, ['Ben UFO']],
      [1, 2, ['Skream']],
    ]);
    const ben = graph.getNodeAttributes('Ben UFO');
    expect(islands[0]!.radius).toBeGreaterThanOrEqual(ben.size);
  });

  it('counts links between community pairs', () => {
    expect(computeBundles(graph)).toEqual([{ a: 0, b: 1, count: 1 }]);
  });
});

describe('label placement', () => {
  const view = { width: 100, height: 100 };
  it('keeps boxes in priority order, dropping overlaps and off-screen ones', () => {
    const boxes = [
      { x: 10, y: 10, width: 40, height: 10 },
      { x: 30, y: 12, width: 40, height: 10 }, // overlaps the first
      { x: 10, y: 50, width: 40, height: 10 },
      { x: 80, y: 80, width: 40, height: 10 }, // runs off the right edge
    ];
    expect(placeLabels(boxes, view)).toEqual([0, 2]);
  });
});

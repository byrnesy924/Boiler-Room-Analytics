import type { EdgeDisplayData, NodeDisplayData } from 'sigma/types';
import type { BrGraph, EdgeAttributes, NodeAttributes } from './buildGraph';
import { EDGE_TYPES } from './edgeTypes';
import { type GraphPalette, PALETTES } from './style';

/** Above this many neighbours, labels follow Sigma's normal density rules instead of forced. */
export const FORCE_LABEL_MAX_NEIGHBOURS = 40;

/** Which cross-community edges to draw: all, none, or exactly these edge keys. */
export type CrossEdgeVisibility = 'all' | 'none' | ReadonlySet<string>;

export type Reducers = {
  nodeReducer: (node: string, data: NodeAttributes) => Partial<NodeDisplayData>;
  edgeReducer: (edge: string, data: EdgeAttributes) => Partial<EdgeDisplayData>;
};

/**
 * Sigma reducers that change how nodes/edges are drawn without touching the graph data.
 *
 * No selection: nodes pass through. Edges inside islands always show; edges between
 * communities follow `crossEdges` (level of detail): 'none' when zoomed out, or, when zoomed
 * in, the set picked by `pickCrossEdges` (the most specific links of on-screen artists).
 * With a selection: the artist and its neighbours keep their colour (drawn on top), everything
 * else dims and loses its label, and only edges touching the artist are drawn, styled by type:
 * played/remixed with arrowheads, collab/b2b ("worked together") as brighter plain lines.
 */
export function selectionReducers(
  graph: BrGraph,
  selectedId: string | null,
  crossEdges: CrossEdgeVisibility = 'all',
  palette: GraphPalette = PALETTES.dark,
): Reducers {
  if (selectedId === null || !graph.hasNode(selectedId)) {
    const showCross = (edge: string): boolean => {
      if (crossEdges === 'all') return true;
      if (crossEdges === 'none') return false;
      return crossEdges.has(edge);
    };
    return {
      nodeReducer: (_n, data) => data,
      edgeReducer: (edge, data) =>
        data.crossCommunity && !showCross(edge) ? { ...data, hidden: true } : data,
    };
  }
  const neighbours = new Set(graph.neighbors(selectedId));
  const forceLabels = neighbours.size <= FORCE_LABEL_MAX_NEIGHBOURS;

  return {
    nodeReducer: (node, data) => {
      if (node === selectedId) return { ...data, highlighted: true, forceLabel: true, zIndex: 2 };
      if (neighbours.has(node)) return { ...data, forceLabel: forceLabels, zIndex: 1 };
      return { ...data, color: palette.dimmedNode, label: null, zIndex: 0 };
    },
    edgeReducer: (edge, data) => {
      if (!graph.hasExtremity(edge, selectedId)) return { ...data, hidden: true };
      const directed = EDGE_TYPES[data.kind].directed;
      return {
        ...data,
        hidden: false, // cross-community edges of the selection always show
        color: directed ? palette.selectedEdge : palette.workedTogetherEdge,
        size: data.size * 2.5,
        type: directed ? 'arrow' : 'line',
        zIndex: directed ? 1 : 2,
      };
    },
  };
}

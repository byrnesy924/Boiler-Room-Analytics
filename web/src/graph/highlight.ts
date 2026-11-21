import type { EdgeDisplayData, NodeDisplayData } from 'sigma/types';
import type { BrGraph, EdgeAttributes, NodeAttributes } from './buildGraph';
import { DIMMED_NODE_COLOUR, SELECTED_EDGE_COLOUR } from './style';

/** Above this many neighbours, labels follow Sigma's normal density rules instead of forced. */
export const FORCE_LABEL_MAX_NEIGHBOURS = 40;

/** Which cross-community edges to draw: all, none, or those touching these (on-screen) nodes. */
export type CrossEdgeVisibility = 'all' | 'none' | ReadonlySet<string>;

export type Reducers = {
  nodeReducer: (node: string, data: NodeAttributes) => Partial<NodeDisplayData>;
  edgeReducer: (edge: string, data: EdgeAttributes) => Partial<EdgeDisplayData>;
};

/**
 * Sigma reducers that change how nodes/edges are drawn without touching the graph data.
 *
 * No selection: nodes pass through. Edges inside islands always show; edges between
 * communities follow `crossEdges` (level of detail): 'none' when zoomed out, or a set of
 * on-screen nodes when zoomed in, so only links leaving what you're looking at are drawn,
 * not lines passing through from elsewhere.
 * With a selection: the artist and its neighbours keep their colour (drawn on top), everything
 * else dims and loses its label, and only edges touching the artist are drawn, with arrowheads
 * on directed ones.
 */
export function selectionReducers(
  graph: BrGraph,
  selectedId: string | null,
  crossEdges: CrossEdgeVisibility = 'all',
): Reducers {
  if (selectedId === null || !graph.hasNode(selectedId)) {
    const showCross = (edge: string): boolean => {
      if (crossEdges === 'all') return true;
      if (crossEdges === 'none') return false;
      return crossEdges.has(graph.source(edge)) || crossEdges.has(graph.target(edge));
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
      return { ...data, color: DIMMED_NODE_COLOUR, label: null, zIndex: 0 };
    },
    edgeReducer: (edge, data) => {
      if (!graph.hasExtremity(edge, selectedId)) return { ...data, hidden: true };
      return {
        ...data,
        color: SELECTED_EDGE_COLOUR,
        size: data.size * 2.5,
        type: graph.isDirected(edge) ? 'arrow' : 'line',
        zIndex: 1,
      };
    },
  };
}

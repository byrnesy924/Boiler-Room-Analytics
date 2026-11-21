import Graph from 'graphology';
import type { EdgeTypeName, GraphEdge, GraphPayload } from '../datasource/contract';
import { GraphLoadError } from '../datasource/errors';
import { EDGE_TYPES } from './edgeTypes';
import { EDGE_COLOUR, communityColour, edgeSize } from './style';

// `type` aliases, not interfaces: graphology requires attribute types with an index signature.
// Note: Sigma reserves the `type` attribute to pick a render program, so the edge type is `kind`.
export type NodeAttributes = {
  label: string;
  x: number;
  y: number;
  size: number;
  color: string;
  community: number;
  communitySize: number;
  degree: number;
};

export type EdgeAttributes = {
  kind: EdgeTypeName;
  weight: number;
  size: number;
  color: string;
};

export type BrGraph = Graph<NodeAttributes, EdgeAttributes>;

/** Stable, unique key: one edge per (type, source, target), as in the exporter. */
export function edgeKey(edge: Pick<GraphEdge, 'type' | 'source' | 'target'>): string {
  return `${edge.type}:${edge.source}->${edge.target}`;
}

/**
 * Pure: validated payload -> graphology graph. A mixed multigraph, because `played`/`remixed`
 * are directed, `collab`/`b2b` undirected, and two names can be linked by several edge types.
 * Throws GraphLoadError('schema') on duplicate nodes or dangling edges.
 */
export function buildGraph(payload: GraphPayload): BrGraph {
  const graph: BrGraph = new Graph<NodeAttributes, EdgeAttributes>({
    type: 'mixed',
    multi: true,
    allowSelfLoops: false,
  });

  for (const node of payload.nodes) {
    if (graph.hasNode(node.id)) {
      throw new GraphLoadError('schema', `Duplicate node id "${node.id}".`);
    }
    graph.addNode(node.id, {
      label: node.label,
      x: node.x,
      y: node.y,
      size: node.size,
      color: communityColour(node.community),
      community: node.community,
      communitySize: node.communitySize,
      degree: node.degree,
    });
  }

  for (const edge of payload.edges) {
    const key = edgeKey(edge);
    if (!graph.hasNode(edge.source) || !graph.hasNode(edge.target)) {
      throw new GraphLoadError('schema', `Edge ${key} references a missing node.`);
    }
    const attributes: EdgeAttributes = {
      kind: edge.type,
      weight: edge.weight,
      size: edgeSize(edge.weight),
      color: EDGE_COLOUR,
    };
    if (EDGE_TYPES[edge.type].directed) {
      graph.addDirectedEdgeWithKey(key, edge.source, edge.target, attributes);
    } else {
      graph.addUndirectedEdgeWithKey(key, edge.source, edge.target, attributes);
    }
  }
  return graph;
}

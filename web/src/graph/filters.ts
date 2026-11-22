import type { EdgeTypeName } from '../datasource/contract';
import type { BrGraph, EdgeAttributes } from './buildGraph';
import { EDGE_TYPES } from './edgeTypes';

/** Which links to show: by type, and only those that happened at least `minWeight` times. */
export type EdgeFilter = { types: ReadonlySet<EdgeTypeName>; minWeight: number };

export const EDGE_TYPE_NAMES = Object.keys(EDGE_TYPES) as EdgeTypeName[];

export const NO_FILTER: EdgeFilter = { types: new Set(EDGE_TYPE_NAMES), minWeight: 1 };

export function isFilterActive(filter: EdgeFilter): boolean {
  return filter.minWeight > 1 || EDGE_TYPE_NAMES.some((t) => !filter.types.has(t));
}

export function edgePasses(
  attributes: Pick<EdgeAttributes, 'kind' | 'weight'>,
  filter: EdgeFilter,
): boolean {
  return filter.types.has(attributes.kind) && attributes.weight >= filter.minWeight;
}

/**
 * Artists with at least one link that passes the filter; the rest are hidden so a filter shows
 * its own network (e.g. only back-to-back sets). Null when the filter is off: everything shows.
 */
export function filteredNodes(graph: BrGraph, filter: EdgeFilter): ReadonlySet<string> | null {
  if (!isFilterActive(filter)) return null;
  const nodes = new Set<string>();
  graph.forEachEdge((_edge, attributes, source, target) => {
    if (!edgePasses(attributes, filter)) return;
    nodes.add(source);
    nodes.add(target);
  });
  return nodes;
}

/** Number of links of each type (for the filter labels). */
export function edgeTypeCounts(graph: BrGraph): Record<EdgeTypeName, number> {
  const counts = Object.fromEntries(EDGE_TYPE_NAMES.map((t) => [t, 0])) as Record<
    EdgeTypeName,
    number
  >;
  graph.forEachEdge((_edge, { kind }) => {
    counts[kind] += 1;
  });
  return counts;
}

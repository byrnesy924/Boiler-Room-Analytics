import type { BrGraph } from './buildGraph';

/**
 * How *specific* a link is: weight / sqrt(degree A × degree B) (degrees are weighted).
 * Weight alone can't rank cross-community links (97% have weight 1). This favours a link
 * between two artists who rarely connect elsewhere over yet another link from a hub.
 */
export function salience(weight: number, degreeA: number, degreeB: number): number {
  return weight / Math.sqrt(Math.max(1, degreeA) * Math.max(1, degreeB));
}

type Scored = { edge: string; score: number };
/** For each node, its cross-community edges, most salient first. */
export type RankedCrossEdges = ReadonlyMap<string, readonly Scored[]>;

const bySalience = (a: Scored, b: Scored) => b.score - a.score || (a.edge < b.edge ? -1 : 1);

/** Precompute once per graph. */
export function rankCrossEdges(graph: BrGraph): RankedCrossEdges {
  const ranked = new Map<string, Scored[]>();
  graph.forEachEdge((edge, attributes, source, target, s, t) => {
    if (!attributes.crossCommunity) return;
    const scored = { edge, score: salience(attributes.weight, s.degree, t.degree) };
    for (const node of [source, target]) {
      const list = ranked.get(node) ?? [];
      list.push(scored);
      ranked.set(node, list);
    }
  });
  for (const list of ranked.values()) list.sort(bySalience);
  return ranked;
}

/** Defaults: each on-screen artist shows its 3 most specific cross links, 300 lines at most. */
export const CROSS_EDGES_PER_NODE = 3;
export const CROSS_EDGES_CAP = 300;

/**
 * Which cross-community edges to draw for the nodes on screen: each node's top `perNode`, then
 * the overall `cap` most salient of those. Bounded, so the view stays readable at any size.
 */
export function pickCrossEdges(
  ranked: RankedCrossEdges,
  onScreen: Iterable<string>,
  perNode = CROSS_EDGES_PER_NODE,
  cap = CROSS_EDGES_CAP,
): Set<string> {
  const candidates = new Map<string, Scored>();
  for (const node of onScreen) {
    for (const scored of ranked.get(node)?.slice(0, perNode) ?? []) {
      candidates.set(scored.edge, scored);
    }
  }
  const chosen = [...candidates.values()];
  if (chosen.length > cap) chosen.sort(bySalience).length = cap;
  return new Set(chosen.map((s) => s.edge));
}

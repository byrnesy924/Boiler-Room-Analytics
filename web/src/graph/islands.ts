import type { BrGraph } from './buildGraph';
import { type EdgeFilter, NO_FILTER, edgePasses } from './filters';

export type Island = {
  community: number;
  /** Centroid and radius (covering every member, including its size) in graph coordinates. */
  x: number;
  y: number;
  radius: number;
  size: number;
  /** Most connected members first (weighted degree), for the overview label. */
  topArtists: string[];
};

/** One per community, largest first. */
export function computeIslands(graph: BrGraph, topN = 3): Island[] {
  type Acc = { sx: number; sy: number; members: string[] };
  const acc = new Map<number, Acc>();
  graph.forEachNode((node, a) => {
    const entry = acc.get(a.community) ?? { sx: 0, sy: 0, members: [] };
    entry.sx += a.x;
    entry.sy += a.y;
    entry.members.push(node);
    acc.set(a.community, entry);
  });

  const islands: Island[] = [];
  for (const [community, { sx, sy, members }] of acc) {
    const x = sx / members.length;
    const y = sy / members.length;
    let radius = 0;
    for (const m of members) {
      const a = graph.getNodeAttributes(m);
      radius = Math.max(radius, Math.hypot(a.x - x, a.y - y) + a.size);
    }
    const topArtists = members
      .map((m) => graph.getNodeAttributes(m))
      .sort((p, q) => q.degree - p.degree || p.label.localeCompare(q.label))
      .slice(0, topN)
      .map((a) => a.label);
    islands.push({ community, x, y, radius, size: members.length, topArtists });
  }
  return islands.sort((p, q) => q.size - p.size || p.community - q.community);
}

export type Bundle = { a: number; b: number; count: number };

/**
 * Links between islands: one per pair of communities, counting the artist-to-artist edges
 * between them. The strongest `limit` pairs, most links first.
 */
export function computeBundles(
  graph: BrGraph,
  limit = 40,
  filter: EdgeFilter = NO_FILTER,
): Bundle[] {
  const counts = new Map<string, Bundle>();
  graph.forEachEdge((_e, attributes, _s, _t, s, t) => {
    if (!attributes.crossCommunity || !edgePasses(attributes, filter)) return;
    const a = Math.min(s.community, t.community);
    const b = Math.max(s.community, t.community);
    const key = `${a}-${b}`;
    const bundle = counts.get(key) ?? { a, b, count: 0 };
    bundle.count += 1;
    counts.set(key, bundle);
  });
  return [...counts.values()]
    .sort((p, q) => q.count - p.count || p.a - q.a || p.b - q.b)
    .slice(0, limit);
}

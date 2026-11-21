import type { BrGraph } from './buildGraph';

export type SearchEntry = { id: string; label: string; key: string; degree: number };
/** Entries pre-sorted by weighted degree (desc), so ties and the empty query need no re-sort. */
export type SearchIndex = readonly SearchEntry[];

/** Lower-case and strip accents, so "bjork" matches "Björk". */
export function normalise(text: string): string {
  return text
    .normalize('NFD')
    .replace(/\p{Diacritic}/gu, '')
    .toLowerCase()
    .trim();
}

export function createSearchIndex(graph: BrGraph): SearchIndex {
  const entries: SearchEntry[] = graph.mapNodes((id, a) => ({
    id,
    label: a.label,
    key: normalise(a.label),
    degree: a.degree,
  }));
  return entries.sort((x, y) => y.degree - x.degree || x.label.localeCompare(y.label));
}

/** 0 exact, 1 prefix, 2 a later word starts with it, 3 substring; null if no match. */
function matchRank(key: string, q: string): number | null {
  if (key === q) return 0;
  if (key.startsWith(q)) return 1;
  const at = key.indexOf(q);
  if (at < 0) return null;
  return /[\s\-_.&(/]/.test(key.charAt(at - 1)) ? 2 : 3;
}

/**
 * Linear scan: ~10k entries take well under a millisecond, so no fuzzy-search library needed.
 * Ranked by match quality, then degree (the index order).
 */
export function searchNodes(index: SearchIndex, query: string, limit = 20): SearchEntry[] {
  const q = normalise(query);
  if (!q) return index.slice(0, limit);
  const buckets: SearchEntry[][] = [[], [], [], []];
  for (const entry of index) {
    const rank = matchRank(entry.key, q);
    if (rank !== null) buckets[rank]?.push(entry);
  }
  return buckets.flat().slice(0, limit);
}

/**
 * Where the graph lives: the graph file itself, or the pointer `graph/v1/latest.json` that names
 * it (contract part 2; StaticFileSource tells them apart). VITE_GRAPH_URL overrides.
 * - default: `data/graph.v1.json` (`npm run data:sync`)
 * - `npm run dev -- --mode published`: the pointer, from the locally published fake bucket
 */
export const GRAPH_URL: string =
  import.meta.env.VITE_GRAPH_URL ??
  `${import.meta.env.BASE_URL}${import.meta.env.MODE === 'published' ? 'graph/v1/latest.json' : 'data/graph.v1.json'}`;

/** The public repository, linked from the header. Update if the repo is renamed. */
export const SOURCE_URL = 'https://github.com/byrnesy924/Boiler-Room-Analytics';

/**
 * Base URL of the chat API (ends in /api/v1), from VITE_CHAT_URL. Unset: the chat plays
 * recorded mock streams (stage 6), so the UI works without a back end.
 */
export const CHAT_URL: string | null = import.meta.env.VITE_CHAT_URL || null;

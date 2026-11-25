/** Where the graph contract file lives. Override per environment with VITE_GRAPH_URL. */
export const GRAPH_URL: string =
  import.meta.env.VITE_GRAPH_URL ?? `${import.meta.env.BASE_URL}data/graph.v1.json`;

/**
 * Base URL of the chat API (ends in /api/v1), from VITE_CHAT_URL. Unset: the chat plays
 * recorded mock streams (stage 6), so the UI works without a back end.
 */
export const CHAT_URL: string | null = import.meta.env.VITE_CHAT_URL || null;

/** Where the graph contract file lives. Override per environment with VITE_GRAPH_URL. */
export const GRAPH_URL: string =
  import.meta.env.VITE_GRAPH_URL ?? `${import.meta.env.BASE_URL}data/graph.v1.json`;

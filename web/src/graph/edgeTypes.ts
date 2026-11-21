import type { EdgeTypeName } from '../datasource/contract';

/** Edge semantics from docs/graph_schema.md. Direction is derived here, not stored per edge. */
export const EDGE_TYPES = {
  played: { directed: true, label: 'Played' },
  remixed: { directed: true, label: 'Remixed' },
  collab: { directed: false, label: 'Collaborated' },
  b2b: { directed: false, label: 'Back to back' },
} as const satisfies Record<EdgeTypeName, { directed: boolean; label: string }>;

import type { GraphPayload } from './contract';

/**
 * The seam between the front end and wherever the graph comes from. Today: a static file
 * exported from the parquet. Later: S3/CloudFront or the back-end API (docs/front_end_design.md,
 * "Front end ↔ back end contract"). Components depend on this interface, never on fetch details.
 */
export interface GraphSource {
  /** Resolves to a validated payload; rejects with GraphLoadError (or an AbortError). */
  load(signal: AbortSignal): Promise<GraphPayload>;
}

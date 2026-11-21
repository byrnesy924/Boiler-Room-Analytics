/** Why loading the graph failed. Drives the message and whether Retry is likely to help. */
export type GraphLoadErrorKind = 'network' | 'http' | 'parse' | 'schema' | 'version' | 'unknown';

export class GraphLoadError extends Error {
  readonly kind: GraphLoadErrorKind;

  constructor(kind: GraphLoadErrorKind, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'GraphLoadError';
    this.kind = kind;
  }
}

export function toGraphLoadError(err: unknown): GraphLoadError {
  if (err instanceof GraphLoadError) return err;
  const message = err instanceof Error ? err.message : String(err);
  return new GraphLoadError('unknown', message, { cause: err });
}

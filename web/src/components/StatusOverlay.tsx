import type { GraphLoadErrorKind } from '../datasource/errors';

const ERROR_TITLES: Record<GraphLoadErrorKind, string> = {
  network: 'Could not reach the server',
  http: 'The graph could not be downloaded',
  parse: 'The graph file is damaged',
  schema: 'The graph file has an unexpected format',
  version: 'The graph file is from a different version',
  unknown: 'Something went wrong',
};

type Props =
  | { variant: 'loading' }
  | { variant: 'empty' }
  | { variant: 'error'; kind: GraphLoadErrorKind; detail: string; onRetry: () => void };

/** Centred message over the graph area for every non-ready state. Plain text only (no HTML). */
export function StatusOverlay(props: Props) {
  return (
    <div className="absolute inset-0 grid place-items-center p-6 text-center">
      {props.variant === 'loading' && (
        <p role="status" className="text-sm text-muted motion-safe:animate-pulse">
          Loading graph…
        </p>
      )}
      {props.variant === 'empty' && (
        <p role="status" className="text-sm text-muted">
          The graph is empty.
        </p>
      )}
      {props.variant === 'error' && (
        <div role="alert" className="max-w-md space-y-3">
          <p className="text-sm font-medium">{ERROR_TITLES[props.kind]}</p>
          <p className="text-xs break-words text-muted">{props.detail}</p>
          <button
            type="button"
            onClick={props.onRetry}
            className="rounded-md border border-border bg-surface px-3 py-1.5 text-sm hover:border-muted focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
          >
            Retry
          </button>
        </div>
      )}
    </div>
  );
}

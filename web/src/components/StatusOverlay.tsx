import type { GraphLoadErrorKind } from '../datasource/errors';

const ERROR_TITLES: Record<GraphLoadErrorKind, string> = {
  network: 'Could not reach the server',
  http: 'The graph could not be downloaded',
  parse: 'The graph file is damaged',
  schema: 'The graph file has an unexpected format',
  version: 'The graph file is from a different version',
  unknown: 'Something went wrong',
};

/** cx, cy, r of the loading skeleton's islands (a loose cluster, largest near the middle). */
const SKELETON_ISLANDS: readonly (readonly [number, number, number])[] = [
  [96, 58, 26],
  [140, 40, 15],
  [52, 34, 13],
  [146, 84, 12],
  [48, 86, 16],
  [104, 104, 8],
  [176, 62, 7],
  [20, 58, 6],
];

type Props =
  | { variant: 'loading' }
  | { variant: 'empty' }
  | { variant: 'error'; kind: GraphLoadErrorKind; detail: string; onRetry: () => void };

/** Centred message over the graph area for every non-ready state. Plain text only (no HTML). */
export function StatusOverlay(props: Props) {
  return (
    <div className="absolute inset-0 grid place-items-center p-6 text-center">
      {props.variant === 'loading' && (
        <div role="status" className="flex flex-col items-center gap-5">
          {/* Skeleton: faint islands where the map will appear, so the wait reads as "map coming". */}
          <svg
            aria-hidden
            viewBox="0 0 200 120"
            className="w-64 max-w-[70vw] fill-border motion-safe:animate-pulse"
          >
            {SKELETON_ISLANDS.map(([cx, cy, r]) => (
              <circle key={`${cx}-${cy}`} cx={cx} cy={cy} r={r} />
            ))}
          </svg>
          <p className="text-sm text-muted">Loading graph…</p>
        </div>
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

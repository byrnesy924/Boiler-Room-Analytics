import { useCallback, useEffect, useState } from 'react';
import type { GraphPayload } from '../datasource/contract';
import { type GraphLoadError, toGraphLoadError } from '../datasource/errors';
import type { GraphSource } from '../datasource/source';

export type GraphDataState =
  | { status: 'loading' }
  | { status: 'ready'; payload: GraphPayload }
  | { status: 'error'; error: GraphLoadError };

/**
 * Loading state machine: loading -> ready | error, and error -> loading on retry().
 * The request is aborted on unmount or when a retry starts, so a stale response never lands.
 * `source` must be stable (module-level or memoised), otherwise every render refetches.
 */
export function useGraphData(source: GraphSource): {
  state: GraphDataState;
  retry: () => void;
} {
  const [state, setState] = useState<GraphDataState>({ status: 'loading' });
  const [attempt, setAttempt] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    source.load(controller.signal).then(
      (payload) => setState({ status: 'ready', payload }),
      (err: unknown) => {
        if (!controller.signal.aborted) setState({ status: 'error', error: toGraphLoadError(err) });
      },
    );
    return () => controller.abort();
  }, [source, attempt]);

  const retry = useCallback(() => {
    setState({ status: 'loading' });
    setAttempt((n) => n + 1);
  }, []);

  return { state, retry };
}

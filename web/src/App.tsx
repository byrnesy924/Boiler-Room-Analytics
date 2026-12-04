import { lazy, Suspense } from 'react';
import { ErrorBoundary } from './components/ErrorBoundary';
import { StatusOverlay } from './components/StatusOverlay';
import { GRAPH_URL, SOURCE_URL } from './config';
import { toGraphLoadError } from './datasource/errors';
import { createStaticFileSource } from './datasource/staticFileSource';
import { useGraphData } from './hooks/useGraphData';
import { useTheme } from './hooks/useTheme';
import { ThemeToggle } from './components/ThemeToggle';

const GraphExplorer = lazy(() => import('./components/GraphExplorer'));
const source = createStaticFileSource(GRAPH_URL); // module-level: stable across renders

export default function App() {
  const { state, retry } = useGraphData(source);
  const [theme, toggleTheme] = useTheme();
  const stats = state.status === 'ready' ? state.payload.stats : null;

  return (
    <div className="flex h-dvh flex-col">
      <header className="flex items-center justify-between gap-4 border-b border-border px-4 py-2">
        <h1 className="text-sm font-medium tracking-wide">Boiler Room Graph</h1>
        <div className="flex items-center gap-3">
          {stats ? (
            <p className="text-xs text-muted tabular-nums">
              {stats.nodes.toLocaleString()} artists · {stats.edges.toLocaleString()} connections
            </p>
          ) : (
            state.status === 'loading' && (
              <span aria-hidden className="h-3 w-44 rounded bg-border motion-safe:animate-pulse" />
            )
          )}
          {/* AGPL section 13: people using the site over a network are offered the source. */}
          <a
            href={SOURCE_URL}
            target="_blank"
            rel="noreferrer"
            title="Source code, licensed under AGPL-3.0"
            className="text-xs text-muted underline underline-offset-2"
          >
            Source
          </a>
          <ThemeToggle theme={theme} onToggle={toggleTheme} />
        </div>
      </header>

      <main className="relative flex-1 overflow-hidden">
        {state.status === 'loading' && <StatusOverlay variant="loading" />}
        {state.status === 'error' && (
          <StatusOverlay
            variant="error"
            kind={state.error.kind}
            detail={state.error.message}
            onRetry={retry}
          />
        )}
        {state.status === 'ready' &&
          (state.payload.nodes.length === 0 ? (
            <StatusOverlay variant="empty" />
          ) : (
            <ErrorBoundary
              fallback={(error, reset) => {
                const e = toGraphLoadError(error);
                return (
                  <StatusOverlay
                    variant="error"
                    kind={e.kind}
                    detail={e.message}
                    onRetry={() => {
                      reset();
                      retry();
                    }}
                  />
                );
              }}
            >
              <Suspense fallback={<StatusOverlay variant="loading" />}>
                <GraphExplorer payload={state.payload} theme={theme} />
              </Suspense>
            </ErrorBoundary>
          ))}
      </main>
    </div>
  );
}

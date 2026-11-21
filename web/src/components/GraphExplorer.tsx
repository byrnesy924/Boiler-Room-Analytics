// Lazy-loaded root of the graph view (React.lazy in App.tsx). It and everything it imports
// (Sigma, graphology, search, panels) download after the page shell has painted.
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { GraphPayload } from '../datasource/contract';
import { buildGraph } from '../graph/buildGraph';
import { createSearchIndex } from '../graph/search';
import { readNodeParam, withNodeParam } from '../state/url';
import { DetailsPanel } from './DetailsPanel';
import { GraphCanvas } from './GraphCanvas';
import { SearchBox } from './SearchBox';

type Props = { payload: GraphPayload };

export default function GraphExplorer({ payload }: Props) {
  const graph = useMemo(() => buildGraph(payload), [payload]);
  const index = useMemo(() => createSearchIndex(graph), [graph]);
  const searchRef = useRef<HTMLInputElement>(null);

  // Selection starts from ?node= if that artist exists; an unknown id is dropped below.
  const [selectedId, setSelectedId] = useState<string | null>(() => {
    const fromUrl = readNodeParam(window.location.search);
    return fromUrl !== null && graph.hasNode(fromUrl) ? fromUrl : null;
  });

  // Keep the URL in sync. replaceState: shareable links without flooding Back history.
  useEffect(() => {
    const next = withNodeParam(window.location.href, selectedId);
    if (next !== `${window.location.pathname}${window.location.search}${window.location.hash}`) {
      window.history.replaceState(null, '', next);
    }
  }, [selectedId]);

  const select = useCallback((id: string | null) => setSelectedId(id), []);
  const close = useCallback(() => {
    setSelectedId(null);
    searchRef.current?.focus(); // don't strand keyboard focus on the removed panel
  }, []);

  // Escape anywhere clears the selection (the search box stops it when it has its own use).
  useEffect(() => {
    if (selectedId === null) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') close();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [selectedId, close]);

  const colourOf = useCallback((id: string) => graph.getNodeAttribute(id, 'color'), [graph]);
  const announcement =
    selectedId === null
      ? ''
      : `Selected ${graph.getNodeAttribute(selectedId, 'label')}, ${graph.neighbors(selectedId).length} connected artists.`;

  return (
    <div className="absolute inset-0">
      <GraphCanvas graph={graph} selectedId={selectedId} onSelect={select} />
      <div className="absolute top-3 left-3 w-72 max-sm:right-3 max-sm:w-auto">
        <SearchBox index={index} colourOf={colourOf} onSelect={select} inputRef={searchRef} />
      </div>
      {selectedId !== null && (
        <DetailsPanel
          key={selectedId}
          graph={graph}
          nodeId={selectedId}
          communityCount={payload.stats.communities}
          onSelect={select}
          onClose={close}
        />
      )}
      <p aria-live="polite" className="sr-only">
        {announcement}
      </p>
    </div>
  );
}

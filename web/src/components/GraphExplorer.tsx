// Lazy-loaded root of the graph view (React.lazy in App.tsx). It and everything it imports
// (Sigma, graphology, search, panels) download after the page shell has painted.
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { GraphPayload } from '../datasource/contract';
import { buildGraph } from '../graph/buildGraph';
import { type EdgeFilter, NO_FILTER, filteredNodes, isFilterActive } from '../graph/filters';
import { computeIslands } from '../graph/islands';
import { pathSteps, shortestPath } from '../graph/paths';
import { createSearchIndex } from '../graph/search';
import { PALETTES, type ThemeName, communityColour } from '../graph/style';
import { readNodeParam, withNodeParam } from '../state/url';
import { DetailsPanel } from './DetailsPanel';
import { ExploreTools } from './ExploreTools';
import { FilterPanel } from './FilterPanel';
import { GraphCanvas } from './GraphCanvas';
import { IslandList, islandName } from './IslandList';
import { Legend } from './Legend';
import { PathFinder } from './PathFinder';
import { SearchBox } from './SearchBox';

type Props = { payload: GraphPayload; theme: ThemeName };

export default function GraphExplorer({ payload, theme }: Props) {
  const palette = PALETTES[theme];
  // Built once per payload; theme changes recolour it in place (GraphCanvas).
  const graph = useMemo(() => buildGraph(payload), [payload]);
  const index = useMemo(() => createSearchIndex(graph), [graph]);
  const islands = useMemo(() => computeIslands(graph, 3), [graph]);
  const searchRef = useRef<HTMLInputElement>(null);
  const panelRef = useRef<HTMLElement>(null);

  // Selection starts from ?node= if that artist exists; an unknown id is dropped below.
  const [selectedId, setSelectedId] = useState<string | null>(() => {
    const fromUrl = readNodeParam(window.location.search);
    return fromUrl !== null && graph.hasNode(fromUrl) ? fromUrl : null;
  });
  const [filter, setFilter] = useState<EdgeFilter>(NO_FILTER);
  const [island, setIsland] = useState<number | null>(null);
  const [pathTarget, setPathTarget] = useState<string | null>(null);

  const filtersOn = isFilterActive(filter);
  const shown = useMemo(() => filteredNodes(graph, filter)?.size ?? null, [graph, filter]);
  const path = useMemo(
    () =>
      selectedId !== null && pathTarget !== null
        ? shortestPath(graph, selectedId, pathTarget, filter)
        : null,
    [graph, selectedId, pathTarget, filter],
  );
  const steps = useMemo(
    () => (path === null ? null : pathSteps(graph, path, filter)),
    [graph, path, filter],
  );

  // Keep the URL in sync. replaceState: shareable links without flooding Back history.
  useEffect(() => {
    const next = withNodeParam(window.location.href, selectedId);
    if (next !== `${window.location.pathname}${window.location.search}${window.location.hash}`) {
      window.history.replaceState(null, '', next);
    }
  }, [selectedId]);

  // A new selection starts without a path (a path always starts at the selected artist).
  const select = useCallback((id: string | null) => {
    setSelectedId(id);
    setPathTarget(null);
  }, []);
  const close = useCallback(() => {
    select(null);
    searchRef.current?.focus(); // don't strand keyboard focus on the removed panel
  }, [select]);
  const pickIsland = useCallback(
    (community: number | null) => {
      select(null);
      setIsland(community);
    },
    [select],
  );

  // Escape anywhere steps back: the selection first, then a picked island. (The search box
  // stops it when it has its own use.)
  useEffect(() => {
    if (selectedId === null && island === null) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== 'Escape') return;
      if (selectedId !== null) close();
      else setIsland(null);
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [selectedId, island, close]);

  const colourOf = useCallback(
    (id: string) => communityColour(graph.getNodeAttribute(id, 'community'), palette),
    [graph, palette],
  );
  const labelOf = useCallback((id: string) => graph.getNodeAttribute(id, 'label'), [graph]);
  const pickedIsland = islands.find((i) => i.community === island) ?? null;

  let announcement = '';
  if (selectedId !== null && pathTarget !== null) {
    announcement =
      steps === null
        ? `${labelOf(selectedId)} and ${labelOf(pathTarget)} are not connected.`
        : `Path from ${labelOf(selectedId)} to ${labelOf(pathTarget)}: ${steps.length} links.`;
  } else if (selectedId !== null) {
    announcement = `Selected ${labelOf(selectedId)}, ${graph.neighbors(selectedId).length} connected artists.`;
  } else if (pickedIsland !== null) {
    announcement = `Showing the island of ${islandName(pickedIsland.topArtists)}, ${pickedIsland.size} artists.`;
  }

  return (
    <div className="absolute inset-0">
      {/* First in tab order: search and explore tools, then zoom controls, legend, details. */}
      <div className="absolute top-3 left-3 z-10 w-72 max-sm:right-3 max-sm:w-auto">
        <SearchBox index={index} colourOf={colourOf} onSelect={select} inputRef={searchRef} />
        <ExploreTools
          islandStatus={pickedIsland === null ? null : islandName(pickedIsland.topArtists, 1)}
          filtersOn={filtersOn}
          islands={
            <IslandList graph={graph} palette={palette} island={island} onPick={pickIsland} />
          }
          filters={<FilterPanel graph={graph} filter={filter} onChange={setFilter} shown={shown} />}
        />
      </div>
      <GraphCanvas
        graph={graph}
        palette={palette}
        selectedId={selectedId}
        onSelect={select}
        panelRef={panelRef}
        filter={filter}
        island={island}
        path={path}
      />
      <Legend graph={graph} palette={palette} />
      {selectedId !== null && (
        <DetailsPanel
          key={selectedId}
          graph={graph}
          nodeId={selectedId}
          colour={colourOf(selectedId)}
          panelRef={panelRef}
          communityCount={payload.stats.communities}
          onSelect={select}
          onClose={close}
        >
          <PathFinder
            index={index}
            colourOf={colourOf}
            label={labelOf}
            from={selectedId}
            target={pathTarget}
            steps={steps}
            filtersOn={filtersOn}
            onTarget={setPathTarget}
            onSelect={select}
          />
        </DetailsPanel>
      )}
      <p aria-live="polite" className="sr-only">
        {announcement}
      </p>
    </div>
  );
}

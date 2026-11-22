import { type ReactNode, type Ref, useEffect, useId, useMemo, useRef, useState } from 'react';
import type { BrGraph } from '../graph/buildGraph';
import { neighbourGroups, type NeighbourGroup } from '../graph/neighbours';

const COLLAPSED_COUNT = 25;

type Props = {
  graph: BrGraph;
  nodeId: string;
  /** Community colour in the current theme. */
  colour: string;
  /** The panel element, so the graph can centre selections in the area it leaves free. */
  panelRef?: Ref<HTMLElement>;
  communityCount: number;
  /** Shown between the header and the neighbour lists (the path finder). */
  children?: ReactNode;
  onSelect: (id: string) => void;
  onClose: () => void;
};

/**
 * Plain-DOM details for the selected artist. Mount with key={nodeId} so "Show all" state
 * resets per artist. Focus moves to the heading so keyboard and screen-reader users land here.
 */
export function DetailsPanel({
  graph,
  nodeId,
  colour,
  panelRef,
  communityCount,
  onSelect,
  onClose,
  children,
}: Props) {
  const node = graph.getNodeAttributes(nodeId);
  const groups = useMemo(() => neighbourGroups(graph, nodeId), [graph, nodeId]);
  const headingRef = useRef<HTMLHeadingElement>(null);
  const headingId = useId();

  useEffect(() => {
    headingRef.current?.focus({ preventScroll: true });
  }, []);

  return (
    <aside
      ref={panelRef}
      aria-labelledby={headingId}
      className="absolute top-3 right-3 bottom-3 flex w-80 flex-col overflow-hidden rounded-lg border border-border bg-surface/95 shadow-xl backdrop-blur max-sm:inset-x-3 max-sm:top-auto max-sm:h-[50dvh] max-sm:w-auto"
    >
      <div className="flex items-start justify-between gap-3 border-b border-border p-4">
        <div className="min-w-0 space-y-1">
          <h2
            id={headingId}
            ref={headingRef}
            tabIndex={-1}
            className="text-base font-medium break-words focus:outline-none"
          >
            {node.label}
          </h2>
          <p className="flex items-center gap-2 text-xs text-muted">
            <span aria-hidden className="size-2 rounded-full" style={{ background: colour }} />
            Community {node.community + 1} of {communityCount} ·{' '}
            {node.communitySize.toLocaleString()} artists
          </p>
          <p className="text-xs text-muted">
            {graph.neighbors(nodeId).length.toLocaleString()} connected artists
          </p>
        </div>
        <button
          type="button"
          onClick={onClose}
          aria-label="Close details"
          className="-m-1 rounded p-1 text-muted hover:text-fg focus-visible:outline-2 focus-visible:outline-accent"
        >
          <svg aria-hidden viewBox="0 0 16 16" className="size-4" fill="none" stroke="currentColor">
            <path d="M4 4l8 8M12 4l-8 8" strokeWidth="1.5" strokeLinecap="round" />
          </svg>
        </button>
      </div>
      {children}
      <div className="flex-1 space-y-5 overflow-y-auto p-4">
        {groups.map((group) => (
          <RelationList key={group.relation} group={group} onSelect={onSelect} />
        ))}
      </div>
    </aside>
  );
}

function RelationList({
  group,
  onSelect,
}: {
  group: NeighbourGroup;
  onSelect: (id: string) => void;
}) {
  const [expanded, setExpanded] = useState(false);
  const items = expanded ? group.items : group.items.slice(0, COLLAPSED_COUNT);
  const hidden = group.items.length - items.length;
  const headingId = useId();

  return (
    // Named section = a "region" landmark, so screen-reader users can jump between relations.
    <section aria-labelledby={headingId}>
      <h3 id={headingId} className="mb-1.5 text-xs font-medium tracking-wide text-muted uppercase">
        {group.label} <span className="tabular-nums">({group.items.length})</span>
      </h3>
      <ul className="space-y-0.5">
        {items.map((item) => (
          <li key={item.id}>
            <button
              type="button"
              onClick={() => onSelect(item.id)}
              className="flex w-full items-baseline justify-between gap-2 rounded px-1.5 py-0.5 text-left text-sm hover:bg-border focus-visible:outline-2 focus-visible:outline-accent"
            >
              <span className="truncate">{item.label}</span>
              {item.weight > 1 && (
                <span className="shrink-0 text-xs text-muted tabular-nums">
                  <span aria-hidden>×{item.weight}</span>
                  <span className="sr-only">, {item.weight} times</span>
                </span>
              )}
            </button>
          </li>
        ))}
      </ul>
      {hidden > 0 && (
        <button
          type="button"
          onClick={() => setExpanded(true)}
          className="mt-1 px-1.5 text-xs text-accent hover:underline focus-visible:outline-2 focus-visible:outline-accent"
        >
          Show all {group.items.length}
        </button>
      )}
    </section>
  );
}

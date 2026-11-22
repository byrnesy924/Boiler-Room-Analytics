import { type ReactNode, useId, useState } from 'react';

type Tab = 'islands' | 'filters';

type Props = {
  islands: ReactNode;
  filters: ReactNode;
  /** Short status shown on the buttons: e.g. the picked island, or that filters are on. */
  islandStatus: string | null;
  filtersOn: boolean;
};

/** "Islands" and "Filters" buttons under the search box; each opens its panel (one at a time). */
export function ExploreTools({ islands, filters, islandStatus, filtersOn }: Props) {
  const [tab, setTab] = useState<Tab | null>(null);
  const panelId = useId();
  const toggle = (next: Tab) => setTab((current) => (current === next ? null : next));

  return (
    <div className="mt-2 flex max-h-[calc(100dvh-15.5rem)] flex-col overflow-hidden rounded-lg border border-border bg-surface/95 shadow-lg backdrop-blur">
      <div className="grid shrink-0 grid-cols-2 text-sm">
        <TabButton
          label="Islands"
          status={islandStatus}
          open={tab === 'islands'}
          controls={panelId}
          onClick={() => toggle('islands')}
        />
        <TabButton
          label="Filters"
          status={filtersOn ? 'On' : null}
          open={tab === 'filters'}
          controls={panelId}
          onClick={() => toggle('filters')}
          divider
        />
      </div>
      {tab !== null && (
        <div
          id={panelId}
          role="region"
          aria-label={tab === 'islands' ? 'Islands' : 'Filters'}
          className="min-h-0 overflow-y-auto border-t border-border"
        >
          {tab === 'islands' ? islands : filters}
        </div>
      )}
    </div>
  );
}

function TabButton({
  label,
  status,
  open,
  controls,
  onClick,
  divider = false,
}: {
  label: string;
  status: string | null;
  open: boolean;
  controls: string;
  onClick: () => void;
  divider?: boolean;
}) {
  return (
    <button
      type="button"
      aria-expanded={open}
      aria-controls={open ? controls : undefined}
      onClick={onClick}
      className={`flex min-w-0 items-center justify-between gap-2 px-3 py-2 text-left hover:bg-border focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-accent ${divider ? 'border-l border-border' : ''} ${open ? 'font-medium' : ''}`}
    >
      <span>{label}</span>
      {status !== null && (
        <span className="truncate rounded bg-border px-1.5 py-0.5 text-xs text-fg">{status}</span>
      )}
    </button>
  );
}

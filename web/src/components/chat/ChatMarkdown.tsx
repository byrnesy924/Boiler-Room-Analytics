import { type ReactNode, memo } from 'react';
import { type LinkTarget, parseLinkTarget } from '../../chat/links';
import { type Inline, inlineText, parseMarkdown } from '../../chat/markdown';

/** What answers can do to the map, and what they need to know about it. */
export type MapActions = {
  hasNode: (id: string) => boolean;
  label: (id: string) => string;
  islandCount: number;
  /** The island (community rank) an artist belongs to. */
  islandOf: (id: string) => number;
  selectNode: (id: string) => void;
  pickIsland: (community: number) => void;
  showPath: (ids: string[]) => void;
};

/** Is a map link usable on the loaded map? Links to ids it doesn't have render as text. */
export function onMap(target: LinkTarget, map: MapActions): boolean {
  switch (target.kind) {
    case 'node':
      return map.hasNode(target.id);
    case 'island':
      return target.community < map.islandCount;
    case 'path':
      return target.ids.every(map.hasNode);
    case 'external':
      return true;
  }
}

/**
 * Renders an answer. Memoised on the text: while streaming, only the growing answer re-renders.
 * Re-parsing the whole answer per delta is fine at chat sizes (a few KB).
 */
export const ChatMarkdown = memo(function ChatMarkdown({
  text,
  map,
}: {
  text: string;
  map: MapActions;
}) {
  return (
    <div className="space-y-2">
      {parseMarkdown(text).map((block, i) =>
        block.type === 'paragraph' ? (
          <p key={i}>{renderInline(block.children, map)}</p>
        ) : block.ordered ? (
          <ol key={i} className="list-decimal space-y-0.5 pl-5">
            {block.items.map((item, j) => (
              <li key={j}>{renderInline(item, map)}</li>
            ))}
          </ol>
        ) : (
          <ul key={i} className="list-disc space-y-0.5 pl-5">
            {block.items.map((item, j) => (
              <li key={j}>{renderInline(item, map)}</li>
            ))}
          </ul>
        ),
      )}
    </div>
  );
});

function renderInline(nodes: Inline[], map: MapActions): ReactNode[] {
  return nodes.map((node, i) => {
    switch (node.type) {
      case 'text':
        return node.text;
      case 'strong':
        return (
          <strong key={i} className="font-semibold">
            {renderInline(node.children, map)}
          </strong>
        );
      case 'em':
        return <em key={i}>{renderInline(node.children, map)}</em>;
      case 'code':
        return (
          <code key={i} className="rounded bg-border px-1 text-[0.85em]">
            {node.text}
          </code>
        );
      case 'link':
        return (
          <AnswerLink
            key={i}
            href={node.href}
            text={inlineText(node.children)}
            label={renderInline(node.children, map)}
            map={map}
          />
        );
    }
  });
}

const LINK =
  'rounded-sm text-accent underline decoration-accent/40 underline-offset-2 hover:decoration-accent focus-visible:outline-2 focus-visible:outline-accent';

function AnswerLink({
  href,
  text,
  label,
  map,
}: {
  href: string;
  /** The label as plain text, for the accessible name. */
  text: string;
  label: ReactNode;
  map: MapActions;
}) {
  const target = parseLinkTarget(href);
  if (target === null || !onMap(target, map)) return <>{label}</>;
  if (target.kind === 'external') {
    return (
      <a href={target.url} target="_blank" rel="noopener noreferrer" className={LINK}>
        {label}
        <span className="sr-only"> (opens in a new tab)</span>
      </a>
    );
  }
  // The visible label starts the accessible name (WCAG 2.5.3) and the action follows. aria-label,
  // not a hidden span: browsers put a space before an absolutely positioned (sr-only) element.
  const [hint, onClick] =
    target.kind === 'node'
      ? [', select on the map', () => map.selectNode(target.id)]
      : target.kind === 'island'
        ? [', show this island on the map', () => map.pickIsland(target.community)]
        : [', draw this path on the map', () => map.showPath(target.ids)];
  return (
    <button
      type="button"
      onClick={onClick}
      aria-label={`${text}${hint}`}
      className={`${LINK} cursor-pointer`}
    >
      {label}
    </button>
  );
}

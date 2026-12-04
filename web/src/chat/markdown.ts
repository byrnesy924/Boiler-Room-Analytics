// A small parser for the contract's Markdown subset (6.6, item 4): paragraphs, emphasis, inline
// code, lists and links. It returns a tree that React renders as elements, so model output is
// never inserted as HTML. A general library (react-markdown: ~40 KB gzip with its parser) would
// support far more than the contract allows; every extra feature is something to sanitise.
// Raw HTML stays literal text; images (![alt](src)) render as their alt text.

export type Inline =
  | { type: 'text'; text: string }
  | { type: 'strong' | 'em'; children: Inline[] }
  | { type: 'code'; text: string }
  | { type: 'link'; href: string; children: Inline[] };

export type Block =
  { type: 'paragraph'; children: Inline[] } | { type: 'list'; ordered: boolean; items: Inline[][] };

const LIST_ITEM = /^\s{0,3}(?:([-*+])|(\d{1,9})[.)])\s+(.*)$/;

export function parseMarkdown(source: string): Block[] {
  const blocks: Block[] = [];
  let paragraph: string[] = [];
  let list: { ordered: boolean; items: string[] } | null = null;

  const flush = () => {
    if (paragraph.length > 0) {
      blocks.push({ type: 'paragraph', children: parseInline(paragraph.join('\n')) });
      paragraph = [];
    }
    if (list !== null) {
      blocks.push({
        type: 'list',
        ordered: list.ordered,
        items: list.items.map((item) => parseInline(item)),
      });
      list = null;
    }
  };

  for (const raw of source.split(/\r?\n/)) {
    const line = raw.trimEnd();
    const item = LIST_ITEM.exec(line);
    if (line.trim() === '') {
      flush();
    } else if (item !== null) {
      const ordered = item[2] !== undefined;
      if (paragraph.length > 0 || (list !== null && list.ordered !== ordered)) flush();
      list ??= { ordered, items: [] };
      list.items.push(item[3] ?? '');
    } else if (list !== null && /^\s/.test(raw)) {
      // An indented line continues the previous item.
      list.items[list.items.length - 1] += ` ${line.trim()}`;
    } else {
      if (list !== null) flush();
      paragraph.push(line.trim());
    }
  }
  flush();
  return blocks;
}

export function parseInline(source: string, allowLinks = true): Inline[] {
  const out: Inline[] = [];
  let text = '';
  const pushText = (s: string) => {
    text += s;
  };
  const pushNode = (node: Inline) => {
    if (text !== '') out.push({ type: 'text', text });
    text = '';
    out.push(node);
  };

  let i = 0;
  while (i < source.length) {
    const ch = source[i] as string;
    const rest = source.slice(i);

    if (
      ch === '\\' &&
      i + 1 < source.length &&
      /[\\`*_[\]()!#+\-.]/.test(source[i + 1] as string)
    ) {
      pushText(source[i + 1] as string);
      i += 2;
      continue;
    }
    if (ch === '\n') {
      pushText(' ');
      i++;
      continue;
    }
    if (ch === '`') {
      const end = source.indexOf('`', i + 1);
      if (end !== -1) {
        pushNode({ type: 'code', text: source.slice(i + 1, end) });
        i = end + 1;
        continue;
      }
    }
    if (ch === '!' && source[i + 1] === '[') {
      const link = matchLink(source, i + 1);
      if (link !== null) {
        pushText(link.label); // images are not allowed: keep the alt text only
        i = link.end;
        continue;
      }
    }
    if (ch === '[' && allowLinks) {
      const link = matchLink(source, i);
      if (link !== null) {
        pushNode({ type: 'link', href: link.href, children: parseInline(link.label, false) });
        i = link.end;
        continue;
      }
    }
    if (ch === '*' || ch === '_') {
      const double = rest.startsWith(ch + ch);
      const marker = double ? ch + ch : ch;
      // `_` inside a word (snake_case) is not emphasis.
      const inWord = ch === '_' && i > 0 && /\w/.test(source[i - 1] as string);
      const end = inWord ? -1 : closing(source, i + marker.length, marker);
      if (end !== -1) {
        pushNode({
          type: double ? 'strong' : 'em',
          children: parseInline(source.slice(i + marker.length, end), allowLinks),
        });
        i = end + marker.length;
        continue;
      }
      pushText(marker);
      i += marker.length;
      continue;
    }
    pushText(ch);
    i++;
  }
  if (text !== '') out.push({ type: 'text', text });
  return out;
}

/** `[label](href)` starting at `start` (the `[`); href has no spaces (ids are percent-encoded). */
function matchLink(source: string, start: number) {
  const close = source.indexOf('](', start + 1);
  if (close === -1 || source.slice(start + 1, close).includes('[')) return null;
  const end = source.indexOf(')', close + 2);
  if (end === -1) return null;
  const href = source.slice(close + 2, end);
  if (href === '' || /\s/.test(href)) return null;
  return { label: source.slice(start + 1, close), href, end: end + 1 };
}

/** Index of the closing emphasis marker: non-empty content, not starting/ending with a space. */
function closing(source: string, from: number, marker: string): number {
  if (from >= source.length || source[from] === ' ') return -1;
  let i = from;
  while (true) {
    const end = source.indexOf(marker, i);
    if (end === -1) return -1;
    // Skip a single marker that is really part of a double one (e.g. `*a **b** c*`).
    if (marker.length === 1 && source[end + 1] === marker) {
      const after = source.indexOf(marker + marker, end + 2);
      if (after === -1) return -1;
      i = after + 2;
      continue;
    }
    if (end > from && source[end - 1] !== ' ') return end;
    i = end + marker.length;
  }
}

/** Inline nodes as plain text (accessible names). */
export function inlineText(nodes: readonly Inline[]): string {
  return nodes
    .map((n) => (n.type === 'text' || n.type === 'code' ? n.text : inlineText(n.children)))
    .join('');
}

/** An answer as plain text, for screen-reader announcements (no link targets or markers). */
export function plainText(source: string): string {
  return parseMarkdown(source)
    .map((b) =>
      b.type === 'paragraph' ? inlineText(b.children) : b.items.map(inlineText).join('; '),
    )
    .join(' ');
}

// Link targets in answers (contract 6.3): node:, island: and path: point into the map; https:
// opens a new tab; anything else (javascript:, data:, relative URLs, ...) is dropped.

export type LinkTarget =
  | { kind: 'node'; id: string }
  | { kind: 'island'; community: number }
  | { kind: 'path'; ids: string[] }
  | { kind: 'external'; url: string };

function decode(part: string): string | null {
  try {
    const id = decodeURIComponent(part);
    return id === '' ? null : id;
  } catch {
    return null; // malformed percent-encoding
  }
}

export function parseLinkTarget(href: string): LinkTarget | null {
  const colon = href.indexOf(':');
  if (colon === -1) return null;
  const scheme = href.slice(0, colon).toLowerCase();
  const rest = href.slice(colon + 1);
  switch (scheme) {
    case 'node': {
      const id = decode(rest);
      return id === null ? null : { kind: 'node', id };
    }
    case 'island': {
      // A size rank today; a stable communityKey later (contract part 3).
      if (!/^\d+$/.test(rest)) return null;
      return { kind: 'island', community: Number(rest) };
    }
    case 'path': {
      const ids = rest.split(',').map(decode);
      if (ids.length < 2 || ids.some((id) => id === null)) return null;
      return { kind: 'path', ids: ids as string[] };
    }
    case 'https': {
      try {
        return { kind: 'external', url: new URL(href).href };
      } catch {
        return null;
      }
    }
    default:
      return null;
  }
}

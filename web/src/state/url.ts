/** The selected artist lives in `?node=<id>` so a view can be shared or bookmarked. */
const PARAM = 'node';

export function readNodeParam(search: string): string | null {
  const value = new URLSearchParams(search).get(PARAM);
  return value === null || value === '' ? null : value;
}

/** Path + query + hash for `history.replaceState`, with the node parameter set or removed. */
export function withNodeParam(href: string, node: string | null): string {
  const url = new URL(href);
  if (node === null) url.searchParams.delete(PARAM);
  else url.searchParams.set(PARAM, node);
  return `${url.pathname}${url.search}${url.hash}`;
}

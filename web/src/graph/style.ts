/**
 * Placeholder visual encoding for stage 1; replaced by a proper palette and theme tokens in
 * stage 3. WebGL can't read CSS custom properties, so colours that match index.css live here.
 */

// The 10 largest communities get a hue (index = community, 0 = largest); the rest share grey.
// Slots 1-8: the dataviz skill's dark-mode categorical steps; 9-10 (cyan, olive) added to reach
// 10. Validated on #0b0d10 (dataviz validate_palette.js): lightness, chroma, contrast and
// adjacent-pair CVD/normal-vision all pass. Every-pair separation can't pass at 10 hues (it
// doesn't at 8), so colour alone is not enough to identify a community: position (clusters)
// helps, and stage 2 names the community in the details panel and hover.
const COMMUNITY_COLOURS = [
  '#3987e5', // blue
  '#d95926', // orange
  '#199e70', // aqua
  '#c98500', // yellow
  '#d55181', // magenta
  '#0ca30c', // green
  '#9085e9', // violet
  '#e66767', // red
  '#1fa3b8', // cyan
  '#8a9a1e', // olive
] as const;
const OTHER_COMMUNITY = '#5b616b';

// Opaque on purpose: Sigma's transparent canvas composites rgba edge colours as if
// premultiplied, which made 18%-alpha grey render near white. This is --color-muted at ~20%
// over --color-bg, pre-blended. Revisit with the theme work in stage 3.
export const EDGE_COLOUR = '#262a30';
export const LABEL_COLOUR = '#e6e8eb'; // = --color-fg
// Selection: non-neighbours recede almost to the background; selected edges stand out.
export const DIMMED_NODE_COLOUR = '#1e2127';
export const SELECTED_EDGE_COLOUR = '#8b929c'; // = --color-muted
export const HOVER_SURFACE_COLOUR = '#14171c'; // = --color-surface
export const HOVER_BORDER_COLOUR = '#3a3f47';

export function communityColour(community: number): string {
  return COMMUNITY_COLOURS[community] ?? OTHER_COMMUNITY;
}

/** Thin edges; heavier play counts slightly thicker, on a log scale. */
export function edgeSize(weight: number): number {
  return 0.4 + 0.3 * Math.log1p(weight);
}

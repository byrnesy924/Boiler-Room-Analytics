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
// Communities outside the top 10: slate blue, 4.9:1 on the background (was grey #5b616b, 3.1:1).
const OTHER_COMMUNITY = '#6f7fa3';

// Opaque on purpose: Sigma's transparent canvas composites rgba edge colours as if
// premultiplied, which made 18%-alpha grey render near white. Subtle dark blue: 1.5:1 on the
// background, and slate nodes sit at 3.6:1 on top of it.
export const EDGE_COLOUR = '#22304a';
// Edges between communities: one step dimmer (1.3:1), so an island's own structure reads first.
export const CROSS_EDGE_COLOUR = '#1a2436';
export const LABEL_COLOUR = '#e6e8eb'; // = --color-fg
export const BACKGROUND_COLOUR = '#0b0d10'; // = --color-bg
// Island-to-island links at overview: brighter than artist edges (they summarise many), drawn
// with 18-60% opacity by strength on a 2D canvas (no premultiplied-alpha issue there).
export const BUNDLE_COLOUR = '#4a6795';
// Selection: non-neighbours recede almost to the background; selected edges stand out.
export const DIMMED_NODE_COLOUR = '#171c26';
export const SELECTED_EDGE_COLOUR = '#8b929c'; // = --color-muted
export const HOVER_SURFACE_COLOUR = '#14171c'; // = --color-surface
export const HOVER_BORDER_COLOUR = '#3a3f47';

export function communityColour(community: number): string {
  return COMMUNITY_COLOURS[community] ?? OTHER_COMMUNITY;
}

/**
 * Edge thickness in graph units (sizes are drawn in graph space, like node sizes): a fraction
 * of the smallest node's radius, slightly thicker for heavier play counts. Sigma's
 * minEdgeThickness keeps them visible when zoomed out.
 */
export function edgeSize(weight: number, unit: number): number {
  return unit * (0.15 + 0.1 * Math.log1p(weight));
}

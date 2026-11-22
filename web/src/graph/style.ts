/**
 * Colours for everything drawn on canvas (WebGL nodes/edges, 2D overlays, hover labels), one
 * palette per theme. WebGL can't read CSS custom properties, so these live in TS; the DOM uses
 * the tokens in index.css. `bg`, `fg`, `muted` and `surface` must match index.css for each theme
 * (style.test.ts checks this).
 */

export type ThemeName = 'dark' | 'light';

export type GraphPalette = {
  /** The 10 largest communities, by community index (0 = largest). */
  communities: readonly string[];
  /** Every community outside the top 10. */
  other: string;
  edge: string;
  /** Edges between communities: one step dimmer, so an island's own structure reads first. */
  crossEdge: string;
  /** Island-to-island links at overview (drawn at 18-60% opacity on a 2D canvas). */
  bundle: string;
  /** Selection: non-neighbours recede almost to the background. */
  dimmedNode: string;
  /** Selection: played/remixed edges (drawn with arrowheads). */
  selectedEdge: string;
  /** Selection: collab/b2b edges ("worked together"), brighter than played/remixed. */
  workedTogetherEdge: string;
  label: string;
  background: string;
  muted: string;
  hoverSurface: string;
  hoverBorder: string;
};

// Categorical slots 1-8 are the dataviz skill's steps for each mode; 9-10 (cyan, olive) were
// added to reach 10. Validated with dataviz validate_palette.js on each background: lightness,
// chroma, adjacent CVD and normal-vision separation pass. Some hues sit below 3:1 (dark: none;
// light: orange, aqua, yellow, magenta), so identity never rests on colour alone: islands are
// labelled and the details panel names the community. Every-pair separation can't pass at 10
// hues; position (islands) does most of the work.
const DARK: GraphPalette = {
  communities: [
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
  ],
  other: '#6f7fa3', // slate blue, 4.9:1 on the background
  // Opaque on purpose: Sigma's transparent canvas composites rgba edge colours as if
  // premultiplied, which made 18%-alpha grey render near white. 1.5:1 on the background.
  edge: '#22304a',
  crossEdge: '#1a2436', // 1.3:1
  bundle: '#4a6795',
  dimmedNode: '#171c26',
  selectedEdge: '#8b929c', // 6.2:1
  workedTogetherEdge: '#c3c8cf',
  label: '#e6e8eb',
  background: '#0b0d10',
  muted: '#8b929c',
  hoverSurface: '#14171c',
  hoverBorder: '#3a3f47',
};

const LIGHT: GraphPalette = {
  communities: [
    '#2a78d6', // blue
    '#eb6834', // orange
    '#1baf7a', // aqua
    '#eda100', // yellow
    '#e87ba4', // magenta
    '#008300', // green
    '#6250d6', // violet
    '#e34948', // red
    '#0e8fa3', // cyan
    '#7a8a12', // olive
  ],
  other: '#7685a6', // 3.4:1 on the background
  edge: '#d3dbe8', // 1.3:1
  crossEdge: '#e0e6ee', // 1.2:1
  bundle: '#8fa4c6',
  dimmedNode: '#e3e7ed',
  selectedEdge: '#5b6470', // 5.6:1
  workedTogetherEdge: '#2e343c',
  label: '#1b1f24',
  background: '#f5f6f8',
  muted: '#5b6470',
  hoverSurface: '#ffffff',
  hoverBorder: '#c9cfd8',
};

export const PALETTES: Record<ThemeName, GraphPalette> = { dark: DARK, light: LIGHT };

export function communityColour(community: number, palette: GraphPalette = DARK): string {
  return palette.communities[community] ?? palette.other;
}

/**
 * Edge thickness in graph units (sizes are drawn in graph space, like node sizes): a fraction
 * of the smallest node's radius, slightly thicker for heavier play counts. Sigma's
 * minEdgeThickness keeps them visible when zoomed out.
 */
export function edgeSize(weight: number, unit: number): number {
  return unit * (0.15 + 0.1 * Math.log1p(weight));
}

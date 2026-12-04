// Overview layer drawn on 2D canvases that Sigma stacks with its own: links between islands
// (above edges, below nodes) and island name labels (above node labels). Drawn after every
// Sigma render. Kept out of the graph itself so search, stats and clicks see only artists.
import type Sigma from 'sigma';
import type { EdgeAttributes, NodeAttributes } from '../graph/buildGraph';
import type { Bundle, Island } from '../graph/islands';
import { type Box, placeLabels } from '../graph/labelPlacement';
import { type GraphPalette, communityColour } from '../graph/style';

type Renderer = Sigma<NodeAttributes, EdgeAttributes>;

/** Islands smaller than this on screen get no label. */
const MIN_LABEL_ISLAND_PX = 28;
/** Islands at least this big on screen list three artists instead of two. */
const THREE_NAME_ISLAND_PX = 90;
const LABEL_FONT = '500 12px system-ui, sans-serif';
const LABEL_HEIGHT = 16;
const DOT_SPACE = 12;

export type OverlayState = { showBundles: boolean; showLabels: boolean; palette: GraphPalette };

/**
 * Size the canvas to the renderer (Sigma doesn't resize canvases added with createCanvas; they
 * stayed at the 300×150 default), draw in CSS pixels on high-DPI screens, and clear.
 */
function prepare(context: CanvasRenderingContext2D, width: number, height: number) {
  const canvas = context.canvas;
  const dpr = window.devicePixelRatio || 1;
  const pixelWidth = Math.round(width * dpr);
  const pixelHeight = Math.round(height * dpr);
  if (canvas.width !== pixelWidth || canvas.height !== pixelHeight) {
    canvas.width = pixelWidth; // resizing also clears the canvas
    canvas.height = pixelHeight;
    canvas.style.width = `${width}px`;
    canvas.style.height = `${height}px`;
  }
  context.setTransform(dpr, 0, 0, dpr, 0, 0);
  context.clearRect(0, 0, width, height);
}

function pixelsPerUnit(renderer: Renderer): number {
  const a = renderer.graphToViewport({ x: 0, y: 0 });
  const b = renderer.graphToViewport({ x: 1, y: 0 });
  return Math.hypot(b.x - a.x, b.y - a.y);
}

export function drawIslandOverlay(
  renderer: Renderer,
  layers: { bundles: CanvasRenderingContext2D; labels: CanvasRenderingContext2D },
  islands: readonly Island[],
  bundles: readonly Bundle[],
  state: OverlayState,
): void {
  const { width, height } = renderer.getDimensions();
  prepare(layers.bundles, width, height);
  prepare(layers.labels, width, height);
  if (!state.showBundles && !state.showLabels) return;

  const scale = pixelsPerUnit(renderer);
  const byCommunity = new Map(islands.map((island) => [island.community, island]));
  const screen = (island: Island) => ({
    ...renderer.graphToViewport({ x: island.x, y: island.y }),
    r: island.radius * scale,
  });

  if (state.showBundles && bundles.length > 0) {
    const ctx = layers.bundles;
    const max = bundles[0]?.count ?? 1;
    ctx.strokeStyle = state.palette.bundle;
    ctx.lineCap = 'round';
    for (const bundle of bundles) {
      const a = byCommunity.get(bundle.a);
      const b = byCommunity.get(bundle.b);
      if (!a || !b) continue;
      const p = screen(a);
      const q = screen(b);
      const length = Math.hypot(q.x - p.x, q.y - p.y);
      if (length <= p.r + q.r) continue; // touching islands: nothing to draw between them
      const ux = (q.x - p.x) / length;
      const uy = (q.y - p.y) / length;
      const strength = Math.sqrt(bundle.count / max);
      ctx.globalAlpha = 0.18 + 0.42 * strength;
      ctx.lineWidth = 0.75 + 2.25 * strength;
      ctx.beginPath();
      // From island edge to island edge, so lines don't cross the islands themselves.
      ctx.moveTo(p.x + ux * p.r, p.y + uy * p.r);
      ctx.lineTo(q.x - ux * q.r, q.y - uy * q.r);
      ctx.stroke();
    }
    ctx.globalAlpha = 1;
  }

  if (state.showLabels) {
    const ctx = layers.labels;
    ctx.font = LABEL_FONT;
    const candidates: { island: Island; text: string; box: Box }[] = [];
    for (const island of islands) {
      const s = screen(island);
      if (s.r < MIN_LABEL_ISLAND_PX) continue;
      const names = island.topArtists.slice(0, s.r >= THREE_NAME_ISLAND_PX ? 3 : 2);
      const text = names.join(' · ');
      const w = DOT_SPACE + ctx.measureText(text).width;
      // Above the island, or below it if there's no room at the top of the view.
      const above = s.y - s.r - 6 - LABEL_HEIGHT;
      const y = above >= 0 ? above : s.y + s.r + 6;
      candidates.push({ island, text, box: { x: s.x - w / 2, y, width: w, height: LABEL_HEIGHT } });
    }
    const kept = placeLabels(
      candidates.map((c) => c.box),
      { width, height },
    );
    ctx.textBaseline = 'middle';
    ctx.lineJoin = 'round';
    for (const i of kept) {
      const { island, text, box } = candidates[i] as (typeof candidates)[number];
      const cy = box.y + LABEL_HEIGHT / 2;
      // Identity on the mark (dot in the island colour), text in the text colour.
      ctx.fillStyle = communityColour(island.community, state.palette);
      ctx.beginPath();
      ctx.arc(box.x + 4, cy, 3.5, 0, Math.PI * 2);
      ctx.fill();
      ctx.lineWidth = 4;
      ctx.strokeStyle = state.palette.background; // halo keeps text readable over nodes and lines
      ctx.strokeText(text, box.x + DOT_SPACE, cy);
      ctx.fillStyle = state.palette.label;
      ctx.fillText(text, box.x + DOT_SPACE, cy);
    }
  }
}

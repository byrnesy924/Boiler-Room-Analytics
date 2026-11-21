import type { BrGraph } from './buildGraph';

export type Box = { minX: number; minY: number; maxX: number; maxY: number };

/**
 * Graph-space box around an artist and its neighbours in the same community (including the
 * node radii), i.e. its local neighbourhood on its island. Neighbours on other islands are
 * left out: including them would zoom out to half the map.
 */
export function neighbourhoodBox(graph: BrGraph, id: string): Box {
  const community = graph.getNodeAttribute(id, 'community');
  const box: Box = { minX: Infinity, minY: Infinity, maxX: -Infinity, maxY: -Infinity };
  const add = (node: string) => {
    const { x, y, size } = graph.getNodeAttributes(node);
    box.minX = Math.min(box.minX, x - size);
    box.minY = Math.min(box.minY, y - size);
    box.maxX = Math.max(box.maxX, x + size);
    box.maxY = Math.max(box.maxY, y + size);
  };
  add(id);
  graph.forEachNeighbor(id, (node, attributes) => {
    if (attributes.community === community) add(node);
  });
  return box;
}

/**
 * Camera ratio that makes a box of `boxPixels` (its larger side, measured at `currentRatio`)
 * fill `fill` of the viewport's smaller side. Clamped so we never zoom out on select and never
 * zoom in absurdly far on a lone node.
 */
export function ratioToFit(
  boxPixels: number,
  viewportPixels: number,
  currentRatio: number,
  fill = 0.5,
  minRatio = 0.01,
): number {
  if (!(boxPixels > 0) || !(viewportPixels > 0)) return currentRatio;
  const ratio = currentRatio * (boxPixels / (viewportPixels * fill));
  return Math.max(minRatio, Math.min(currentRatio, ratio));
}

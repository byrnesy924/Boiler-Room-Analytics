export type Box = { x: number; y: number; width: number; height: number };

/**
 * Greedy label placement: take boxes in priority order (e.g. largest island first) and keep
 * each one that lies inside the viewport and doesn't overlap a kept box (with `padding`).
 * Returns the indices of the kept boxes.
 */
export function placeLabels(
  boxes: readonly Box[],
  viewport: { width: number; height: number },
  padding = 4,
): number[] {
  const kept: number[] = [];
  const overlaps = (p: Box, q: Box) =>
    p.x < q.x + q.width + padding &&
    q.x < p.x + p.width + padding &&
    p.y < q.y + q.height + padding &&
    q.y < p.y + p.height + padding;

  boxes.forEach((box, i) => {
    const inside =
      box.x >= 0 &&
      box.y >= 0 &&
      box.x + box.width <= viewport.width &&
      box.y + box.height <= viewport.height;
    if (inside && kept.every((k) => !overlaps(box, boxes[k] as Box))) kept.push(i);
  });
  return kept;
}

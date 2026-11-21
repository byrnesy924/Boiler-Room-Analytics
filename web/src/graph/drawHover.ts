import type { Attributes } from 'graphology-types';
import type { Settings } from 'sigma/settings';
import type { NodeDisplayData, PartialButFor } from 'sigma/types';
import { HOVER_BORDER_COLOUR, HOVER_SURFACE_COLOUR, LABEL_COLOUR } from './style';

/**
 * Label box for hovered/highlighted nodes. Sigma's default draws a white box, which made our
 * light label text unreadable on the dark theme. Same geometry, dark surface and hairline.
 */
export function drawDarkNodeHover<
  N extends Attributes = Attributes,
  E extends Attributes = Attributes,
  G extends Attributes = Attributes,
>(
  context: CanvasRenderingContext2D,
  data: PartialButFor<NodeDisplayData, 'x' | 'y' | 'size' | 'label' | 'color'>,
  settings: Settings<N, E, G>,
): void {
  const size = settings.labelSize;
  context.font = `${settings.labelWeight} ${size}px ${settings.labelFont}`;
  const label = data.label ?? '';
  const padding = 4;
  const textWidth = label ? context.measureText(label).width : 0;
  const boxX = data.x + data.size + 2;
  const boxY = data.y - size / 2 - padding;
  const boxWidth = textWidth + padding * 2 + 2;
  const boxHeight = size + padding * 2;

  // Ring around the node itself.
  context.beginPath();
  context.arc(data.x, data.y, data.size + 2, 0, Math.PI * 2);
  context.lineWidth = 2;
  context.strokeStyle = LABEL_COLOUR;
  context.stroke();

  if (!label) return;
  context.beginPath();
  context.roundRect(boxX, boxY, boxWidth, boxHeight, 4);
  context.fillStyle = HOVER_SURFACE_COLOUR;
  context.fill();
  context.lineWidth = 1;
  context.strokeStyle = HOVER_BORDER_COLOUR;
  context.stroke();

  context.fillStyle = LABEL_COLOUR;
  context.textBaseline = 'middle';
  context.fillText(label, boxX + padding + 1, data.y);
  context.textBaseline = 'alphabetic';
}

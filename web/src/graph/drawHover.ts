import type { Attributes } from 'graphology-types';
import type { Settings } from 'sigma/settings';
import type { NodeDisplayData, PartialButFor } from 'sigma/types';
import type { GraphPalette } from './style';

/**
 * Label box for hovered/highlighted nodes, in the theme's colours. Sigma's default always draws
 * a white box, which made the dark theme's light label text unreadable. Same geometry.
 */
export function makeDrawNodeHover(palette: GraphPalette) {
  return function drawNodeHover<
    N extends Attributes = Attributes,
    E extends Attributes = Attributes,
    G extends Attributes = Attributes,
  >(
    context: CanvasRenderingContext2D,
    data: PartialButFor<NodeDisplayData, 'x' | 'y' | 'size' | 'label' | 'color'>,
    settings: Settings<N, E, G>,
  ): void {
    drawHover(context, data, settings.labelSize, settings.labelWeight, settings.labelFont, palette);
  };
}

function drawHover(
  context: CanvasRenderingContext2D,
  data: PartialButFor<NodeDisplayData, 'x' | 'y' | 'size' | 'label' | 'color'>,
  size: number,
  weight: string,
  font: string,
  palette: GraphPalette,
): void {
  context.font = `${weight} ${size}px ${font}`;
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
  context.strokeStyle = palette.label;
  context.stroke();

  if (!label) return;
  context.beginPath();
  context.roundRect(boxX, boxY, boxWidth, boxHeight, 4);
  context.fillStyle = palette.hoverSurface;
  context.fill();
  context.lineWidth = 1;
  context.strokeStyle = palette.hoverBorder;
  context.stroke();

  context.fillStyle = palette.label;
  context.textBaseline = 'middle';
  context.fillText(label, boxX + padding + 1, data.y);
  context.textBaseline = 'alphabetic';
}

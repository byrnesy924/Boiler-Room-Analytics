import { useEffect, useRef } from 'react';
import Sigma from 'sigma';
import type { BrGraph, EdgeAttributes, NodeAttributes } from '../graph/buildGraph';
import { pickCrossEdges, rankCrossEdges } from '../graph/crossEdges';
import { drawDarkNodeHover } from '../graph/drawHover';
import { neighbourhoodBox, ratioToFit } from '../graph/focus';
import { type CrossEdgeVisibility, selectionReducers } from '../graph/highlight';
import { computeBundles, computeIslands } from '../graph/islands';
import { LABEL_COLOUR } from '../graph/style';
import { drawIslandOverlay } from './islandOverlay';

type Props = {
  graph: BrGraph;
  selectedId: string | null;
  onSelect: (id: string | null) => void;
};

/** Camera ratio above which cross-community edges are hidden (1 = whole graph in view; 0.2 =
 * zoomed in 5x). Communities are weak, so these edges muddy the map until you are close; even
 * then only the most specific few per on-screen artist are drawn (pickCrossEdges). Above it,
 * the overview shows island-to-island links and island labels instead. */
const ZOOMED_OUT_RATIO = 0.2;
/** Wait this long after the camera stops before recomputing which nodes are on screen. */
const SETTLE_MS = 120;
/** Share of the view the selected artist's neighbourhood fills after a click. */
const FOCUS_FILL = 0.42;

const prefersReducedMotion = () => window.matchMedia('(prefers-reduced-motion: reduce)').matches;

function applyReducers(
  renderer: Sigma<NodeAttributes, EdgeAttributes>,
  graph: BrGraph,
  selectedId: string | null,
  crossEdges: CrossEdgeVisibility,
) {
  const { nodeReducer, edgeReducer } = selectionReducers(graph, selectedId, crossEdges);
  renderer.setSetting('nodeReducer', nodeReducer);
  renderer.setSetting('edgeReducer', edgeReducer);
}

/** Nodes whose centre is inside the viewport (plus a small margin). */
function nodesOnScreen(renderer: Sigma<NodeAttributes, EdgeAttributes>, graph: BrGraph) {
  const { width, height } = renderer.getDimensions();
  const margin = 40;
  const onScreen = new Set<string>();
  graph.forEachNode((node, { x, y }) => {
    const p = renderer.graphToViewport({ x, y });
    if (p.x > -margin && p.y > -margin && p.x < width + margin && p.y < height + margin) {
      onScreen.add(node);
    }
  });
  return onScreen;
}

/** WebGL canvas. The graph is a plain mutable object: never put 10k+ nodes in React state. */
export function GraphCanvas({ graph, selectedId, onSelect }: Props) {
  const containerRef = useRef<HTMLDivElement>(null);
  const rendererRef = useRef<Sigma<NodeAttributes, EdgeAttributes> | null>(null);
  const hasFocusedRef = useRef(false);
  const selectedRef = useRef(selectedId);
  const crossEdgesRef = useRef<CrossEdgeVisibility>('none');
  // Latest callback without re-creating Sigma when the parent re-renders.
  const onSelectRef = useRef(onSelect);
  useEffect(() => {
    onSelectRef.current = onSelect;
  }, [onSelect]);

  // Create the renderer once per graph.
  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;
    const renderer = new Sigma<NodeAttributes, EdgeAttributes>(graph, container, {
      labelColor: { color: LABEL_COLOUR },
      labelFont: 'system-ui, sans-serif',
      labelSize: 12,
      // Sizes are in graph units (set by the exporter relative to node spacing), so nodes
      // scale with zoom like map features instead of piling up as fixed-size dots.
      itemSizesReference: 'positions',
      // Nodes grow more slowly than distances when zooming in (sqrt), so artists separate.
      zoomToSizeRatioFunction: Math.sqrt,
      labelRenderedSizeThreshold: 7, // level of detail: labels only once a node is big on screen
      labelDensity: 0.07,
      defaultEdgeType: 'line',
      zIndex: true, // so the selection draws above dimmed nodes
      defaultDrawNodeHover: drawDarkNodeHover,
    });
    renderer.on('clickNode', ({ node }) => onSelectRef.current(node));
    renderer.on('clickStage', () => onSelectRef.current(null));
    renderer.on('enterNode', () => (container.style.cursor = 'pointer'));
    renderer.on('leaveNode', () => (container.style.cursor = ''));
    rendererRef.current = renderer;
    hasFocusedRef.current = false;
    // Level of detail for cross-community edges. Zoomed out: none (applied at once when the
    // threshold is crossed). Zoomed in: those touching on-screen nodes, recomputed once the
    // camera settles so panning stays smooth.
    const ranked = rankCrossEdges(graph);
    const updateCrossEdges = () => {
      crossEdgesRef.current =
        renderer.getCamera().ratio > ZOOMED_OUT_RATIO
          ? 'none'
          : pickCrossEdges(ranked, nodesOnScreen(renderer, graph));
      applyReducers(renderer, graph, selectedRef.current, crossEdgesRef.current);
    };
    updateCrossEdges();
    let settleTimer: ReturnType<typeof setTimeout> | undefined;
    renderer.getCamera().on('updated', ({ ratio }) => {
      clearTimeout(settleTimer);
      if (ratio > ZOOMED_OUT_RATIO) {
        if (crossEdgesRef.current !== 'none') updateCrossEdges();
        return;
      }
      settleTimer = setTimeout(updateCrossEdges, SETTLE_MS);
    });
    // Overview layer: island-to-island links (above edges) and island labels (above labels).
    const bundleContext = renderer
      .createCanvas('islandBundles', { afterLayer: 'edges' })
      .getContext('2d');
    const labelContext = renderer
      .createCanvas('islandLabels', { afterLayer: 'labels' })
      .getContext('2d');
    const islands = computeIslands(graph);
    const bundles = computeBundles(graph);
    if (bundleContext && labelContext) {
      renderer.on('afterRender', () => {
        const overview =
          renderer.getCamera().ratio > ZOOMED_OUT_RATIO && selectedRef.current === null;
        drawIslandOverlay(
          renderer,
          { bundles: bundleContext, labels: labelContext },
          islands,
          bundles,
          { showBundles: overview, showLabels: overview },
        );
      });
    }
    // Dev-only handle for debugging in the console and probing in tests; stripped from builds.
    if (import.meta.env.DEV) Object.assign(window, { __sigma: renderer });
    return () => {
      clearTimeout(settleTimer);
      rendererRef.current = null;
      renderer.kill(); // frees the WebGL contexts and listeners
    };
  }, [graph]);

  // Apply the selection: restyle via reducers (graph data untouched) and centre the camera.
  useEffect(() => {
    selectedRef.current = selectedId;
    const renderer = rendererRef.current;
    if (!renderer) return;
    applyReducers(renderer, graph, selectedId, crossEdgesRef.current);

    if (selectedId === null || !graph.hasNode(selectedId)) return;
    // Don't use getNodeDisplayData here: right after setSetting it can hold raw graph
    // coordinates instead of the normalised ones the camera uses (sent the camera off-screen).
    // Convert graph -> viewport -> framed graph (camera space) via the public API instead.
    const { x, y } = graph.getNodeAttributes(selectedId);
    const position = renderer.viewportToFramedGraph(renderer.graphToViewport({ x, y }));
    const camera = renderer.getCamera();
    // Zoom so the artist's neighbourhood on its island fills half the view.
    const box = neighbourhoodBox(graph, selectedId);
    const p1 = renderer.graphToViewport({ x: box.minX, y: box.minY });
    const p2 = renderer.graphToViewport({ x: box.maxX, y: box.maxY });
    const { width, height } = renderer.getDimensions();
    const ratio = ratioToFit(
      Math.max(Math.abs(p2.x - p1.x), Math.abs(p2.y - p1.y)),
      Math.min(width, height),
      camera.ratio,
      FOCUS_FILL,
    );
    const target = { x: position.x, y: position.y, ratio };
    // First focus on a fresh renderer (e.g. opening a ?node= link): jump, don't animate. An
    // animation started this early was being cut short (camera stopped at ratio ~0.98).
    if (!hasFocusedRef.current || prefersReducedMotion()) camera.setState(target);
    else void camera.animate(target, { duration: 450 });
    hasFocusedRef.current = true;
  }, [graph, selectedId]);

  return (
    <div
      ref={containerRef}
      role="img"
      aria-label={`Network graph of ${graph.order.toLocaleString()} artists and ${graph.size.toLocaleString()} connections. Use the search box to explore it with a keyboard.`}
      className="absolute inset-0"
    />
  );
}

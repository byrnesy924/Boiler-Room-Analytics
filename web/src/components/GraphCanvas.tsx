import { useEffect, useRef } from 'react';
import Sigma from 'sigma';
import type { BrGraph, EdgeAttributes, NodeAttributes } from '../graph/buildGraph';
import { drawDarkNodeHover } from '../graph/drawHover';
import { selectionReducers } from '../graph/highlight';
import { LABEL_COLOUR } from '../graph/style';

type Props = {
  graph: BrGraph;
  selectedId: string | null;
  onSelect: (id: string | null) => void;
};

const prefersReducedMotion = () => window.matchMedia('(prefers-reduced-motion: reduce)').matches;

/** WebGL canvas. The graph is a plain mutable object: never put 10k+ nodes in React state. */
export function GraphCanvas({ graph, selectedId, onSelect }: Props) {
  const containerRef = useRef<HTMLDivElement>(null);
  const rendererRef = useRef<Sigma<NodeAttributes, EdgeAttributes> | null>(null);
  const hasFocusedRef = useRef(false);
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
    // Dev-only handle for debugging in the console and probing in tests; stripped from builds.
    if (import.meta.env.DEV) Object.assign(window, { __sigma: renderer });
    return () => {
      rendererRef.current = null;
      renderer.kill(); // frees the WebGL contexts and listeners
    };
  }, [graph]);

  // Apply the selection: restyle via reducers (graph data untouched) and centre the camera.
  useEffect(() => {
    const renderer = rendererRef.current;
    if (!renderer) return;
    const { nodeReducer, edgeReducer } = selectionReducers(graph, selectedId);
    renderer.setSetting('nodeReducer', nodeReducer);
    renderer.setSetting('edgeReducer', edgeReducer);

    if (selectedId === null || !graph.hasNode(selectedId)) return;
    // Don't use getNodeDisplayData here: right after setSetting it can hold raw graph
    // coordinates instead of the normalised ones the camera uses (sent the camera off-screen).
    // Convert graph -> viewport -> framed graph (camera space) via the public API instead.
    const { x, y } = graph.getNodeAttributes(selectedId);
    const position = renderer.viewportToFramedGraph(renderer.graphToViewport({ x, y }));
    const camera = renderer.getCamera();
    const target = { x: position.x, y: position.y, ratio: Math.min(camera.ratio, 0.35) };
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

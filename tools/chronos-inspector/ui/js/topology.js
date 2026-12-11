import { appState, toggleSelectedNode } from './state.js';
import { inspectFlowMessage } from './inspector.js';

const ROLE_COLORS = {
  client: '#38bdf8',
  service: '#a78bfa',
  broker: '#fbbf24',
  database: '#34d399',
};

const ROLE_COLUMNS = {
  client: 0,
  service: 1,
  broker: 2,
  database: 2,
};

let onNodeFilterChanged = null;

export function setTopologyNodeChangeHandler(handler) {
  onNodeFilterChanged = handler;
}

function isTestTopicNode(id) {
  return id.startsWith('kafka:chronos.test.');
}

/**
 * Computes the intersection point where a ray from a rectangle's center
 * toward `(tx, ty)` exits the rectangle border (plus optional padding).
 */
function rectBorderPoint(rect, tx, ty, pad = 4) {
  const cx = rect.x + rect.w / 2;
  const cy = rect.y + rect.h / 2;
  const dx = tx - cx;
  const dy = ty - cy;
  if (dx === 0 && dy === 0) return { x: cx, y: cy };

  const hw = rect.w / 2 + pad;
  const hh = rect.h / 2 + pad;
  const scaleX = dx !== 0 ? hw / Math.abs(dx) : Infinity;
  const scaleY = dy !== 0 ? hh / Math.abs(dy) : Infinity;
  const t = Math.min(scaleX, scaleY);
  return { x: cx + dx * t, y: cy + dy * t };
}

/** Evaluates a quadratic Bezier curve at parameter `t` in `[0, 1]`. */
function quadPoint(p0, ctrl, p2, t) {
  const mt = 1 - t;
  return {
    x: mt * mt * p0.x + 2 * mt * t * ctrl.x + t * t * p2.x,
    y: mt * mt * p0.y + 2 * mt * t * ctrl.y + t * t * p2.y,
  };
}

export function renderTopology() {
  const container = document.getElementById('topology-container');
  const filterPill = document.getElementById('topo-node-filter');
  const filterName = document.getElementById('topo-node-filter-name');
  const inspectTopicBtn = document.getElementById('btn-inspect-selected-topic');

  const selectedNode = appState.selectedNode;
  if (filterPill && filterName) {
    filterPill.hidden = !selectedNode;
    filterName.textContent = selectedNode || '';
  }
  if (inspectTopicBtn) {
    const isKafkaTopic = Boolean(selectedNode && selectedNode.startsWith('kafka:'));
    inspectTopicBtn.hidden = !isKafkaTopic;
  }

  const visibleNodes = appState.nodes.filter(
    (n) => appState.showTestTopics || !isTestTopicNode(n.id) || n.id === selectedNode,
  );
  const visibleIds = new Set(visibleNodes.map((n) => n.id));
  const visibleEdges = appState.edges.filter(
    (e) => visibleIds.has(e.from) && visibleIds.has(e.to),
  );

  if (!visibleNodes.length) {
    container.innerHTML =
      '<div class="empty-state">Waiting for traffic on <code>POST /api/telemetry/ingest</code>, <code>POST /v1/traces</code>, or Kafka topics...</div>';
    return;
  }

  // Stable layered architecture layout: Clients -> Services -> Topics & Stores
  const columns = [
    { label: 'Clients', nodes: [] },
    { label: 'Services', nodes: [] },
    { label: 'Topics & Stores', nodes: [] },
  ];
  for (const node of visibleNodes) {
    const col = ROLE_COLUMNS[node.role] ?? 1;
    columns[col].nodes.push(node);
  }
  const activeCols = columns.filter((c) => c.nodes.length > 0);
  const maxRows = Math.max(...activeCols.map((c) => c.nodes.length), 1);

  const nodeW = 180;
  const nodeH = 54;
  const colGap = 270;
  const rowGap = 94;
  const padX = 40;
  const padY = 48;

  const width = Math.max(820, padX * 2 + (activeCols.length - 1) * colGap + nodeW);
  const height = Math.max(360, padY * 2 + (maxRows - 1) * rowGap + nodeH);

  const pos = new Map();
  const colHeaders = [];
  activeCols.forEach((col, cIdx) => {
    const x = padX + cIdx * colGap;
    const colHeight = (col.nodes.length - 1) * rowGap + nodeH;
    const startY = Math.max(padY, (height - colHeight) / 2);
    colHeaders.push({ x: x + nodeW / 2, text: col.label });
    col.nodes.forEach((node, rIdx) => {
      pos.set(node.id, {
        x,
        y: startY + rIdx * rowGap,
        w: nodeW,
        h: nodeH,
        node,
      });
    });
  });

  // Compute active edges & neighbors
  const activeEdges = new Set();
  const activeNodes = new Set();

  if (selectedNode && visibleIds.has(selectedNode)) {
    activeNodes.add(selectedNode);
    for (const edge of visibleEdges) {
      if (edge.from === selectedNode || edge.to === selectedNode) {
        activeEdges.add(`${edge.from}=>${edge.to}`);
        activeNodes.add(edge.from);
        activeNodes.add(edge.to);
      }
    }
  } else {
    const highlightCorr =
      appState.selectedTrace !== 'all' ? appState.selectedTrace : appState.activeCorrelationId;

    if (highlightCorr) {
      for (const m of appState.messages) {
        if (m.correlation_id === highlightCorr && visibleIds.has(m.from) && visibleIds.has(m.to)) {
          activeEdges.add(`${m.from}=>${m.to}`);
          activeNodes.add(m.from);
          activeNodes.add(m.to);
        }
      }
    }
  }

  const ns = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(ns, 'svg');
  svg.setAttribute('viewBox', `0 0 ${width} ${height}`);
  svg.setAttribute('width', '100%');
  svg.setAttribute('height', String(height));

  // Glow filters & arrowhead markers
  const defs = document.createElementNS(ns, 'defs');

  const nodeGlow = document.createElementNS(ns, 'filter');
  nodeGlow.setAttribute('id', 'node-glow');
  nodeGlow.setAttribute('x', '-20%');
  nodeGlow.setAttribute('y', '-20%');
  nodeGlow.setAttribute('width', '140%');
  nodeGlow.setAttribute('height', '140%');
  const nodeDrop = document.createElementNS(ns, 'feDropShadow');
  nodeDrop.setAttribute('dx', '0');
  nodeDrop.setAttribute('dy', '0');
  nodeDrop.setAttribute('stdDeviation', '4.5');
  nodeDrop.setAttribute('flood-color', '#38bdf8');
  nodeDrop.setAttribute('flood-opacity', '0.75');
  nodeGlow.appendChild(nodeDrop);
  defs.appendChild(nodeGlow);

  const edgeGlow = document.createElementNS(ns, 'filter');
  edgeGlow.setAttribute('id', 'edge-glow');
  edgeGlow.setAttribute('x', '-15%');
  edgeGlow.setAttribute('y', '-15%');
  edgeGlow.setAttribute('width', '130%');
  edgeGlow.setAttribute('height', '130%');
  const edgeDrop = document.createElementNS(ns, 'feDropShadow');
  edgeDrop.setAttribute('dx', '0');
  edgeDrop.setAttribute('dy', '0');
  edgeDrop.setAttribute('stdDeviation', '2.5');
  edgeDrop.setAttribute('flood-color', '#38bdf8');
  edgeDrop.setAttribute('flood-opacity', '0.55');
  edgeGlow.appendChild(edgeDrop);
  defs.appendChild(edgeGlow);

  for (const [id, color] of [
    ['arrow-dim', '#475569'],
    ['arrow-active', '#38bdf8'],
    ['arrow-incoming', '#a78bfa'],
    ['arrow-error', '#f87171'],
    ['arrow-comp', '#fbbf24'],
  ]) {
    const marker = document.createElementNS(ns, 'marker');
    marker.setAttribute('id', id);
    marker.setAttribute('viewBox', '0 0 10 10');
    marker.setAttribute('refX', '9');
    marker.setAttribute('refY', '5');
    marker.setAttribute('markerWidth', '7');
    marker.setAttribute('markerHeight', '7');
    marker.setAttribute('orient', 'auto');
    const path = document.createElementNS(ns, 'path');
    path.setAttribute('d', 'M 0 1 L 10 5 L 0 9 z');
    path.setAttribute('fill', color);
    marker.appendChild(path);
    defs.appendChild(marker);
  }
  svg.appendChild(defs);

  // Column labels
  for (const hdr of colHeaders) {
    const txt = document.createElementNS(ns, 'text');
    txt.setAttribute('x', String(hdr.x));
    txt.setAttribute('y', '22');
    txt.setAttribute('text-anchor', 'middle');
    txt.setAttribute('fill', '#64748b');
    txt.setAttribute('font-size', '10.5');
    txt.setAttribute('font-weight', '600');
    txt.setAttribute('letter-spacing', '0.06em');
    txt.textContent = hdr.text.toUpperCase();
    svg.appendChild(txt);
  }

  // Layer groups so highlighted edges & pill labels always sit cleanly above dimmed elements
  const dimEdgesLayer = document.createElementNS(ns, 'g');
  const nodesLayer = document.createElementNS(ns, 'g');
  const hotEdgesLayer = document.createElementNS(ns, 'g');
  const labelsLayer = document.createElementNS(ns, 'g');

  const edgeKeys = new Set(visibleEdges.map((e) => `${e.from}=>${e.to}`));

  // Build edges
  for (const edge of visibleEdges) {
    const a = pos.get(edge.from);
    const b = pos.get(edge.to);
    if (!a || !b) continue;

    const isHot = activeEdges.has(`${edge.from}=>${edge.to}`);
    const isDimmed = Boolean(selectedNode && !isHot);

    let stroke = '#334155';
    let markerId = 'arrow-dim';
    if (isHot) {
      if (edge.last_kind === 'error') {
        stroke = '#f87171';
        markerId = 'arrow-error';
      } else if (edge.last_kind === 'compensate') {
        stroke = '#fbbf24';
        markerId = 'arrow-comp';
      } else if (selectedNode && edge.to === selectedNode && edge.from !== selectedNode) {
        // Incoming link into the selected node gets a distinct purple highlight
        stroke = '#a78bfa';
        markerId = 'arrow-incoming';
      } else {
        stroke = '#38bdf8';
        markerId = 'arrow-active';
      }
    }

    const acx = a.x + a.w / 2;
    const acy = a.y + a.h / 2;
    const bcx = b.x + b.w / 2;
    const bcy = b.y + b.h / 2;

    const isBidirectional = edgeKeys.has(`${edge.to}=>${edge.from}`);
    const sameCol = Math.abs(a.x - b.x) < 1;
    const dx = bcx - acx;
    const dy = bcy - acy;

    // Curve control point so parallel/same-column/bidirectional edges separate cleanly
    let ctrlX = (acx + bcx) / 2;
    let ctrlY = (acy + bcy) / 2;
    if (sameCol) {
      const arc = Math.min(115, 58 + Math.abs(dy) * 0.2);
      const side = dx === 0 && isBidirectional && dy < 0 ? -1 : 1;
      ctrlX += arc * side;
    } else if (isBidirectional) {
      ctrlY += dx >= 0 ? -36 : 36;
    } else {
      ctrlY += dx >= 0 ? -12 : 16;
    }

    // Clip endpoints cleanly to node borders so arrowheads are 100% visible outside nodes
    const startPt = rectBorderPoint(a, ctrlX, ctrlY, 2);
    const endPt = rectBorderPoint(b, ctrlX, ctrlY, 5);

    const path = document.createElementNS(ns, 'path');
    path.setAttribute('d', `M ${startPt.x} ${startPt.y} Q ${ctrlX} ${ctrlY} ${endPt.x} ${endPt.y}`);
    path.setAttribute('fill', 'none');
    path.setAttribute('stroke', stroke);
    path.setAttribute('stroke-width', isHot ? (selectedNode ? '3' : '2.4') : '1.3');
    path.setAttribute('stroke-opacity', isDimmed ? '0.07' : isHot ? '1' : '0.45');
    path.setAttribute('marker-end', `url(#${markerId})`);
    if (isHot && selectedNode) {
      path.setAttribute('filter', 'url(#edge-glow)');
    }
    path.style.cursor = 'pointer';

    const onEdgeClick = () => {
      const latest = [...appState.messages]
        .reverse()
        .find((m) => m.from === edge.from && m.to === edge.to);
      if (latest) inspectFlowMessage(latest);
    };
    path.addEventListener('click', onEdgeClick);

    if (isHot) {
      hotEdgesLayer.appendChild(path);
    } else {
      dimEdgesLayer.appendChild(path);
    }

    // Hide labels on unrelated dimmed edges when a node is selected to keep connections crystal clear
    if (isDimmed) continue;

    const mid = quadPoint(startPt, { x: ctrlX, y: ctrlY }, endPt, 0.5);
    const labelText = `${edge.protocols.join('/')} (${edge.count})`;

    if (isHot) {
      const pillG = document.createElementNS(ns, 'g');
      pillG.style.cursor = 'pointer';
      pillG.addEventListener('click', onEdgeClick);

      const estW = Math.max(54, labelText.length * 6.5 + 14);
      const estH = 18;
      const pillRect = document.createElementNS(ns, 'rect');
      pillRect.setAttribute('x', String(mid.x - estW / 2));
      pillRect.setAttribute('y', String(mid.y - estH / 2));
      pillRect.setAttribute('width', String(estW));
      pillRect.setAttribute('height', String(estH));
      pillRect.setAttribute('rx', '9');
      pillRect.setAttribute('fill', '#0b1222');
      pillRect.setAttribute('stroke', stroke);
      pillRect.setAttribute('stroke-width', '1.2');
      pillG.appendChild(pillRect);

      const text = document.createElementNS(ns, 'text');
      text.setAttribute('x', String(mid.x));
      text.setAttribute('y', String(mid.y + 3.5));
      text.setAttribute('text-anchor', 'middle');
      text.setAttribute('fill', '#f1f5f9');
      text.setAttribute('font-size', '10');
      text.setAttribute('font-weight', '600');
      text.setAttribute('font-family', 'ui-monospace, monospace');
      text.textContent = labelText;
      pillG.appendChild(text);

      labelsLayer.appendChild(pillG);
    } else {
      const text = document.createElementNS(ns, 'text');
      text.setAttribute('x', String(mid.x));
      text.setAttribute('y', String(mid.y - 4));
      text.setAttribute('text-anchor', 'middle');
      text.setAttribute('fill', '#64748b');
      text.setAttribute('font-size', '9.5');
      text.setAttribute('font-family', 'ui-monospace, monospace');
      text.textContent = labelText;
      dimEdgesLayer.appendChild(text);
    }
  }

  // Draw nodes
  for (const { x, y, w, h, node } of pos.values()) {
    const color = ROLE_COLORS[node.role] || '#a78bfa';
    const isSelected = selectedNode === node.id;
    const isHot = activeNodes.has(node.id);
    const isDimmed = Boolean(selectedNode && !isHot);

    const g = document.createElementNS(ns, 'g');
    g.setAttribute('class', 'topo-node');
    g.setAttribute('role', 'button');
    g.setAttribute('tabindex', '0');
    g.setAttribute('aria-pressed', String(isSelected));
    g.setAttribute('aria-label', `Filter by node ${node.id}`);
    if (isDimmed) {
      g.setAttribute('opacity', '0.22');
    }

    const activateNode = () => {
      toggleSelectedNode(node.id);
      if (onNodeFilterChanged) onNodeFilterChanged();
    };

    g.addEventListener('click', activateNode);
    g.addEventListener('keydown', (ev) => {
      if (ev.key === 'Enter') {
        activateNode();
      } else if (ev.key === ' ') {
        ev.preventDefault();
      }
    });
    g.addEventListener('keyup', (ev) => {
      if (ev.key === ' ') {
        activateNode();
      }
    });

    if (isSelected) {
      const ring = document.createElementNS(ns, 'rect');
      ring.setAttribute('x', String(x - 4));
      ring.setAttribute('y', String(y - 4));
      ring.setAttribute('width', String(w + 8));
      ring.setAttribute('height', String(h + 8));
      ring.setAttribute('rx', '13');
      ring.setAttribute('fill', 'none');
      ring.setAttribute('stroke', '#38bdf8');
      ring.setAttribute('stroke-width', '2');
      ring.setAttribute('filter', 'url(#node-glow)');
      g.appendChild(ring);
    }

    const rect = document.createElementNS(ns, 'rect');
    rect.setAttribute('x', String(x));
    rect.setAttribute('y', String(y));
    rect.setAttribute('width', String(w));
    rect.setAttribute('height', String(h));
    rect.setAttribute('rx', '10');
    rect.setAttribute('fill', isSelected ? '#1d325a' : isHot ? '#172542' : '#11192c');
    rect.setAttribute('stroke', isSelected ? '#38bdf8' : isHot ? color : '#273554');
    rect.setAttribute('stroke-width', isSelected ? '2.4' : isHot ? '2' : '1.2');
    g.appendChild(rect);

    const title = document.createElementNS(ns, 'text');
    title.setAttribute('x', String(x + w / 2));
    title.setAttribute('y', String(y + 23));
    title.setAttribute('text-anchor', 'middle');
    title.setAttribute('fill', '#eef2ff');
    title.setAttribute('font-size', '12');
    title.setAttribute('font-weight', '600');
    title.textContent = node.id.length > 22 ? `${node.id.slice(0, 20)}..` : node.id;
    g.appendChild(title);

    const sub = document.createElementNS(ns, 'text');
    sub.setAttribute('x', String(x + w / 2));
    sub.setAttribute('y', String(y + 40));
    sub.setAttribute('text-anchor', 'middle');
    sub.setAttribute('fill', color);
    sub.setAttribute('font-size', '10');
    sub.setAttribute('font-family', 'ui-monospace, monospace');
    sub.textContent = `${node.role} · ${node.message_count} hops`;
    g.appendChild(sub);

    nodesLayer.appendChild(g);
  }

  // Layer order: dimmed edges -> nodes -> highlighted glowing edges -> pill badges on top
  svg.append(dimEdgesLayer, nodesLayer, hotEdgesLayer, labelsLayer);

  container.innerHTML = '';
  container.appendChild(svg);
}

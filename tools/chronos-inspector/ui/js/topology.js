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

export function renderTopology() {
  const container = document.getElementById('topology-container');
  const filterPill = document.getElementById('topo-node-filter');
  const filterName = document.getElementById('topo-node-filter-name');

  const selectedNode = appState.selectedNode;
  if (filterPill && filterName) {
    filterPill.hidden = !selectedNode;
    filterName.textContent = selectedNode || '';
  }

  const nodes = appState.nodes;
  const edges = appState.edges;

  if (!nodes.length) {
    container.innerHTML =
      '<div class="empty-state">Waiting for traffic on <code>POST /api/telemetry/ingest</code>, <code>POST /v1/traces</code>, or Kafka topics...</div>';
    return;
  }

  // Group nodes dynamically into columns: Clients -> Services -> Brokers & Databases
  const columns = [[], [], []];
  for (const node of nodes) {
    const col = ROLE_COLUMNS[node.role] ?? 1;
    columns[col].push(node);
  }
  const activeCols = columns.filter((c) => c.length > 0);
  const maxRows = Math.max(...activeCols.map((c) => c.length), 1);

  const nodeW = 175;
  const nodeH = 54;
  const colGap = 250;
  const rowGap = 86;
  const padX = 36;
  const padY = 34;

  const width = Math.max(760, padX * 2 + (activeCols.length - 1) * colGap + nodeW);
  const height = Math.max(320, padY * 2 + (maxRows - 1) * rowGap + nodeH);

  const pos = new Map();
  activeCols.forEach((colNodes, cIdx) => {
    const colHeight = (colNodes.length - 1) * rowGap + nodeH;
    const startY = (height - colHeight) / 2;
    colNodes.forEach((node, rIdx) => {
      pos.set(node.id, {
        x: padX + cIdx * colGap,
        y: startY + rIdx * rowGap,
        node,
      });
    });
  });

  // Compute connected edges & neighbors when a node is selected; otherwise use active trace
  const activeEdges = new Set();
  const activeNodes = new Set();

  if (selectedNode) {
    activeNodes.add(selectedNode);
    for (const edge of edges) {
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
        if (m.correlation_id === highlightCorr) {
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

  // Arrowhead markers + selection glow filter
  const defs = document.createElementNS(ns, 'defs');
  const glow = document.createElementNS(ns, 'filter');
  glow.setAttribute('id', 'node-glow');
  glow.setAttribute('x', '-20%');
  glow.setAttribute('y', '-20%');
  glow.setAttribute('width', '140%');
  glow.setAttribute('height', '140%');
  const feDrop = document.createElementNS(ns, 'feDropShadow');
  feDrop.setAttribute('dx', '0');
  feDrop.setAttribute('dy', '0');
  feDrop.setAttribute('stdDeviation', '4');
  feDrop.setAttribute('flood-color', '#38bdf8');
  feDrop.setAttribute('flood-opacity', '0.75');
  glow.appendChild(feDrop);
  defs.appendChild(glow);

  for (const [id, color] of [
    ['arrow-dim', '#475569'],
    ['arrow-active', '#38bdf8'],
    ['arrow-error', '#f87171'],
    ['arrow-comp', '#fbbf24'],
  ]) {
    const marker = document.createElementNS(ns, 'marker');
    marker.setAttribute('id', id);
    marker.setAttribute('viewBox', '0 0 10 10');
    marker.setAttribute('refX', '8');
    marker.setAttribute('refY', '5');
    marker.setAttribute('markerWidth', '6');
    marker.setAttribute('markerHeight', '6');
    marker.setAttribute('orient', 'auto-start-reverse');
    const path = document.createElementNS(ns, 'path');
    path.setAttribute('d', 'M 0 1 L 10 5 L 0 9 z');
    path.setAttribute('fill', color);
    marker.appendChild(path);
    defs.appendChild(marker);
  }
  svg.appendChild(defs);

  // Draw edges
  for (const edge of edges) {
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
      } else {
        stroke = '#38bdf8';
        markerId = 'arrow-active';
      }
    }

    const ax = a.x + nodeW / 2;
    const ay = a.y + nodeH / 2;
    const bx = b.x + nodeW / 2;
    const by = b.y + nodeH / 2;

    const dx = bx - ax;
    const bend = a.x === b.x ? 46 : dx >= 0 ? -18 : 26;
    const mx = (ax + bx) / 2 + (a.x === b.x ? bend : 0);
    const my = (ay + by) / 2 + (a.x === b.x ? 0 : bend);

    const path = document.createElementNS(ns, 'path');
    path.setAttribute('d', `M ${ax} ${ay} Q ${mx} ${my} ${bx} ${by}`);
    path.setAttribute('fill', 'none');
    path.setAttribute('stroke', stroke);
    path.setAttribute('stroke-width', isHot ? '2.4' : '1.4');
    path.setAttribute('stroke-opacity', isDimmed ? '0.16' : isHot ? '1' : '0.55');
    path.setAttribute('marker-end', `url(#${markerId})`);
    path.style.cursor = 'pointer';

    path.addEventListener('click', () => {
      const latest = [...appState.messages]
        .reverse()
        .find((m) => m.from === edge.from && m.to === edge.to);
      if (latest) inspectFlowMessage(latest);
    });
    svg.appendChild(path);

    const label = document.createElementNS(ns, 'text');
    label.setAttribute('x', String(mx));
    label.setAttribute('y', String(my - 4));
    label.setAttribute('text-anchor', 'middle');
    label.setAttribute('fill', isHot ? '#e2e8f0' : '#64748b');
    label.setAttribute('fill-opacity', isDimmed ? '0.2' : '1');
    label.setAttribute('font-size', '10');
    label.setAttribute('font-family', 'ui-monospace, monospace');
    label.textContent = `${edge.protocols.join('/')} (${edge.count})`;
    svg.appendChild(label);
  }

  // Draw nodes on top of edges
  for (const { x, y, node } of pos.values()) {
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
      g.setAttribute('opacity', '0.25');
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
      ring.setAttribute('width', String(nodeW + 8));
      ring.setAttribute('height', String(nodeH + 8));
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
    rect.setAttribute('width', String(nodeW));
    rect.setAttribute('height', String(nodeH));
    rect.setAttribute('rx', '10');
    rect.setAttribute('fill', isSelected ? '#1f335c' : isHot ? '#1b2a4a' : '#131d36');
    rect.setAttribute('stroke', isSelected ? '#38bdf8' : isHot ? color : '#2b3d69');
    rect.setAttribute('stroke-width', isSelected ? '2.6' : isHot ? '2.2' : '1.2');
    g.appendChild(rect);

    const title = document.createElementNS(ns, 'text');
    title.setAttribute('x', String(x + nodeW / 2));
    title.setAttribute('y', String(y + 23));
    title.setAttribute('text-anchor', 'middle');
    title.setAttribute('fill', '#eef2ff');
    title.setAttribute('font-size', '12');
    title.setAttribute('font-weight', '600');
    title.textContent = node.id.length > 22 ? `${node.id.slice(0, 20)}..` : node.id;
    g.appendChild(title);

    const sub = document.createElementNS(ns, 'text');
    sub.setAttribute('x', String(x + nodeW / 2));
    sub.setAttribute('y', String(y + 40));
    sub.setAttribute('text-anchor', 'middle');
    sub.setAttribute('fill', color);
    sub.setAttribute('font-size', '10');
    sub.setAttribute('font-family', 'ui-monospace, monospace');
    sub.textContent = `${node.role} · ${node.message_count} hops`;
    g.appendChild(sub);

    svg.appendChild(g);
  }

  container.innerHTML = '';
  container.appendChild(svg);
}

import { appState } from './state.js';
import { inspectFlowMessage } from './inspector.js';

export function renderSequence() {
  const container = document.getElementById('sequence-container');
  const filterPill = document.getElementById('seq-node-filter');
  const filterName = document.getElementById('seq-node-filter-name');

  const selectedNode = appState.selectedNode;
  if (filterPill && filterName) {
    filterPill.hidden = !selectedNode;
    filterName.textContent = selectedNode || '';
  }

  const traceFilter = appState.selectedTrace;
  let filtered =
    traceFilter === 'all'
      ? appState.messages
      : appState.messages.filter((m) => m.correlation_id === traceFilter);

  if (selectedNode) {
    filtered = filtered.filter((m) => m.from === selectedNode || m.to === selectedNode);
  }

  if (traceFilter === 'all') {
    filtered = filtered.slice(-40);
  }

  if (!filtered.length) {
    const emptyMsg = selectedNode
      ? `No trace hops involving <code>${escapeHtml(selectedNode)}</code> yet.`
      : 'No trace hops captured yet.';
    container.innerHTML = `<div class="empty-state">${emptyMsg}</div>`;
    return;
  }

  // Dynamically collect lifelines in order of first appearance
  const lifelines = [];
  for (const m of filtered) {
    if (!lifelines.includes(m.from)) lifelines.push(m.from);
    if (!lifelines.includes(m.to)) lifelines.push(m.to);
  }

  const colW = 165;
  const rowH = 38;
  const padX = 95;
  const headerH = 44;
  const width = Math.max(760, padX * 2 + (lifelines.length - 1) * colW);
  const height = headerH + filtered.length * rowH + 24;

  const ns = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(ns, 'svg');
  svg.setAttribute('viewBox', `0 0 ${width} ${height}`);
  svg.setAttribute('width', '100%');
  svg.setAttribute('height', String(height));

  const colX = new Map();
  lifelines.forEach((name, idx) => {
    const x = padX + idx * colW;
    colX.set(name, x);
    const isSelected = selectedNode === name;

    const line = document.createElementNS(ns, 'line');
    line.setAttribute('x1', String(x));
    line.setAttribute('y1', String(headerH));
    line.setAttribute('x2', String(x));
    line.setAttribute('y2', String(height - 10));
    line.setAttribute('stroke', isSelected ? '#38bdf8' : '#25345c');
    line.setAttribute('stroke-dasharray', '4 4');
    svg.appendChild(line);

    const pill = document.createElementNS(ns, 'rect');
    pill.setAttribute('x', String(x - 68));
    pill.setAttribute('y', '8');
    pill.setAttribute('width', '136');
    pill.setAttribute('height', '26');
    pill.setAttribute('rx', '6');
    pill.setAttribute('fill', isSelected ? '#1f335c' : '#182340');
    pill.setAttribute('stroke', isSelected ? '#38bdf8' : '#374c82');
    pill.setAttribute('stroke-width', isSelected ? '2' : '1');
    svg.appendChild(pill);

    const text = document.createElementNS(ns, 'text');
    text.setAttribute('x', String(x));
    text.setAttribute('y', '25');
    text.setAttribute('text-anchor', 'middle');
    text.setAttribute('fill', '#eef2ff');
    text.setAttribute('font-size', '11');
    text.setAttribute('font-weight', '600');
    text.textContent = name.length > 18 ? `${name.slice(0, 16)}..` : name;
    svg.appendChild(text);
  });

  filtered.forEach((msg, idx) => {
    const y = headerH + 24 + idx * rowH;
    const x1 = colX.get(msg.from);
    const x2 = colX.get(msg.to);
    if (x1 == null || x2 == null) return;

    const color =
      msg.kind === 'error'
        ? '#f87171'
        : msg.kind === 'compensate'
          ? '#fbbf24'
          : msg.kind === 'response'
            ? '#34d399'
            : '#38bdf8';

    const g = document.createElementNS(ns, 'g');
    g.style.cursor = 'pointer';
    g.addEventListener('click', () => inspectFlowMessage(msg));

    const line = document.createElementNS(ns, 'line');
    line.setAttribute('x1', String(x1));
    line.setAttribute('y1', String(y));
    line.setAttribute('x2', String(x2));
    line.setAttribute('y2', String(y));
    line.setAttribute('stroke', color);
    line.setAttribute('stroke-width', '2');
    g.appendChild(line);

    const dir = x2 >= x1 ? 1 : -1;
    const arrow = document.createElementNS(ns, 'polygon');
    arrow.setAttribute(
      'points',
      `${x2},${y} ${x2 - dir * 8},${y - 4} ${x2 - dir * 8},${y + 4}`,
    );
    arrow.setAttribute('fill', color);
    g.appendChild(arrow);

    const label = document.createElementNS(ns, 'text');
    label.setAttribute('x', String((x1 + x2) / 2));
    label.setAttribute('y', String(y - 6));
    label.setAttribute('text-anchor', 'middle');
    label.setAttribute('fill', '#cbd5f5');
    label.setAttribute('font-size', '11');
    const summary = msg.summary.length > 52 ? `${msg.summary.slice(0, 50)}..` : msg.summary;
    label.textContent = `[${msg.protocol}] ${summary}`;
    g.appendChild(label);

    svg.appendChild(g);
  });

  container.innerHTML = '';
  container.appendChild(svg);
}

function escapeHtml(str) {
  return String(str ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;');
}

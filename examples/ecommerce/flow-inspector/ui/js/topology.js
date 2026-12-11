/** Live SVG microservice topology highlighting, hop banner, and paced playback queue. */

import { NODE_COORDS, colorForKind, state } from './state.js';

const ALL_EDGE_CLASSES = [
  'hot-request',
  'hot-response',
  'hot-event',
  'hot-compensate',
  'hot-error',
  'visited-request',
  'visited-response',
  'visited-event',
  'visited-compensate',
  'visited-error',
];

const reducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

export function getStepDelayMs() {
  if (reducedMotion) return 0;
  const speedSelect = document.getElementById('playback-speed');
  return Number(speedSelect?.value) || 0;
}

function edgeIdFor(from, to) {
  const direct = `edge-${from}-${to}`;
  if (document.getElementById(direct)) return direct;
  const rev = `edge-${to}-${from}`;
  if (document.getElementById(rev)) return rev;
  return null;
}

export function clearTopologyHighlights() {
  for (const el of document.querySelectorAll('.node-group')) {
    el.classList.remove('active', 'active-err', 'visited', 'visited-err');
  }
  for (const el of document.querySelectorAll('.edge-line')) {
    el.classList.remove(...ALL_EDGE_CLASSES);
  }
  const dot = document.getElementById('packet-dot');
  if (dot) {
    dot.setAttribute('cx', '-20');
    dot.setAttribute('cy', '-20');
  }
}

export function updateHopBanner(msg) {
  const banner = document.getElementById('hop-banner-text');
  if (!msg) {
    banner.textContent =
      'Waiting for flow — click "Happy Path Order ($45)" or "Saga Rollback ($999 Declined)" above.';
    return;
  }
  const traceMsgs = state.messages.filter((m) => m.correlation_id === msg.correlation_id);
  const stepIdx = traceMsgs.findIndex((m) => m.seq === msg.seq) + 1;

  const badge = document.createElement('span');
  badge.className = `badge kind-${msg.kind}`;
  badge.textContent = `${msg.protocol} · ${msg.kind}`;

  const route = document.createElement('span');
  route.textContent = `Step ${stepIdx}/${traceMsgs.length} · ${msg.from} → ${msg.to}: ${msg.summary}`;

  const traceSpan = document.createElement('span');
  traceSpan.className = 'hop-banner-trace';
  traceSpan.textContent = `(${msg.correlation_id})`;

  banner.replaceChildren(badge, route, traceSpan);
}

export function paintPersistentTopology(currentMsg) {
  clearTopologyHighlights();
  if (!currentMsg) {
    updateHopBanner(null);
    return;
  }

  const flowMsgs = state.messages.filter(
    (m) => m.correlation_id === currentMsg.correlation_id && m.seq <= currentMsg.seq,
  );

  for (const m of flowMsgs) {
    const isErr = m.kind === 'error' || m.kind === 'compensate';
    const fromNode = document.getElementById(`node-${m.from}`);
    const toNode = document.getElementById(`node-${m.to}`);
    for (const node of [fromNode, toNode]) {
      node?.classList.add(isErr ? 'visited-err' : 'visited');
    }

    const edgeId = edgeIdFor(m.from, m.to);
    const edgeEl = edgeId ? document.getElementById(edgeId) : null;
    if (edgeEl) edgeEl.classList.add(`visited-${m.kind}`);
  }

  const activeCls =
    currentMsg.kind === 'error' || currentMsg.kind === 'compensate' ? 'active-err' : 'active';
  document.getElementById(`node-${currentMsg.from}`)?.classList.add(activeCls);
  document.getElementById(`node-${currentMsg.to}`)?.classList.add(activeCls);

  const curEdgeId = edgeIdFor(currentMsg.from, currentMsg.to);
  const curEdgeEl = curEdgeId ? document.getElementById(curEdgeId) : null;
  if (curEdgeEl) {
    curEdgeEl.classList.remove(
      'hot-request',
      'hot-response',
      'hot-event',
      'hot-compensate',
      'hot-error',
    );
    curEdgeEl.classList.add(`hot-${currentMsg.kind}`);
  }

  const dot = document.getElementById('packet-dot');
  const a = NODE_COORDS[currentMsg.from];
  const b = NODE_COORDS[currentMsg.to];
  if (dot && a && b) {
    dot.setAttribute('fill', colorForKind(currentMsg.kind));
    const delayMs = getStepDelayMs();
    if (delayMs > 0) {
      const animDuration = Math.min(360, Math.max(160, delayMs - 60));
      const startTime = performance.now();
      const token = state.animToken;
      const step = (now) => {
        if (token !== state.animToken) return;
        const t = Math.min(1, (now - startTime) / animDuration);
        dot.setAttribute('cx', String(a.x + (b.x - a.x) * t));
        dot.setAttribute('cy', String(a.y + (b.y - a.y) * t));
        if (t < 1) requestAnimationFrame(step);
      };
      requestAnimationFrame(step);
    } else {
      dot.setAttribute('cx', String(b.x));
      dot.setAttribute('cy', String(b.y));
    }
  }

  updateHopBanner(currentMsg);
}

export async function pumpAnimationQueue(onStep) {
  if (state.animating) return;
  state.animating = true;
  const myToken = state.animToken;

  while (state.animQueue.length > 0 && myToken === state.animToken) {
    const nextMsg = state.animQueue.shift();
    onStep(nextMsg);
    const delay = getStepDelayMs();
    if (delay > 0 && state.animQueue.length > 0) {
      await new Promise((resolve) => setTimeout(resolve, delay));
    }
  }
  state.animating = false;
}

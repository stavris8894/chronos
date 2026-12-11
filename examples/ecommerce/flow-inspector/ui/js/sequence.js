/** 8-lane Server-to-Server Sequence Diagram and correlation trace filter pills. */

import { LANES, state } from './state.js';

export function renderTracePills({ onSelectTrace, onSelectMessage }) {
  const container = document.getElementById('trace-pills');
  const grouped = Object.groupBy(state.messages, (m) => m.correlation_id || 'uncorrelated');
  const traceIds = Object.keys(grouped);

  const pills = [];
  const allBtn = document.createElement('button');
  allBtn.type = 'button';
  allBtn.className = 'pill';
  allBtn.textContent = `All Flows (${state.messages.length})`;
  allBtn.setAttribute('aria-pressed', String(state.selectedTrace === 'ALL'));
  allBtn.addEventListener('click', () => onSelectTrace('ALL'));
  pills.push(allBtn);

  for (const id of traceIds) {
    const list = grouped[id] ?? [];
    const hasErr = list.some((m) => m.kind === 'error' || m.kind === 'compensate');
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'pill';
    btn.textContent = `${hasErr ? '↩ ' : '✓ '}${id} (${list.length})`;
    btn.setAttribute('aria-pressed', String(state.selectedTrace === id));
    btn.addEventListener('click', () => {
      onSelectTrace(id);
      const lastInTrace = list.at(-1);
      if (lastInTrace) onSelectMessage(lastInTrace, true);
    });
    pills.push(btn);
  }

  container.replaceChildren(...pills);
}

export function renderSequence({ onSelectMessage }) {
  const rowsEl = document.getElementById('seq-rows');
  const filtered =
    state.selectedTrace === 'ALL'
      ? state.messages
      : state.messages.filter((m) => (m.correlation_id || 'uncorrelated') === state.selectedTrace);

  document.getElementById('msg-count').textContent = `${filtered.length} messages`;

  if (filtered.length === 0) {
    const empty = document.createElement('div');
    empty.className = 'empty-state';
    empty.textContent =
      'Click "Happy Path Order ($45)" or "Saga Rollback ($999 Declined)" above to watch real gRPC, Saga, Compaction, and CloudEvents messages flow across servers.';
    rowsEl.replaceChildren(empty);
    return;
  }

  const colStep = 100 / LANES.length;
  const nodes = filtered.map((msg) => {
    const fromIdx = Math.max(0, LANES.indexOf(msg.from));
    const toIdx = Math.max(0, LANES.indexOf(msg.to));
    const fromPct = (fromIdx + 0.5) * colStep;
    const toPct = (toIdx + 0.5) * colStep;
    const leftPct = Math.min(fromPct, toPct);
    const widthPct = Math.max(Math.abs(toPct - fromPct), 2);
    const goingRight = toPct >= fromPct;

    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = `seq-row-btn kind-${msg.kind}`;
    btn.dataset.seq = String(msg.seq);
    if (state.selectedSeq === msg.seq) {
      btn.setAttribute('aria-current', 'true');
    }

    const track = document.createElement('div');
    track.className = 'arrow-track';

    const bar = document.createElement('div');
    bar.className = 'arrow-bar';
    bar.style.insetInlineStart = `${leftPct}%`;
    bar.style.inlineSize = `${widthPct}%`;
    track.appendChild(bar);

    const head = document.createElement('div');
    head.className = `arrow-head ${goingRight ? 'right' : 'left'}`;
    head.style.insetInlineStart = goingRight ? `calc(${toPct}% - 7px)` : `${toPct}%`;
    track.appendChild(head);

    const label = document.createElement('span');
    label.className = 'arrow-label';
    const latency = msg.duration_ms != null ? ` · ${msg.duration_ms}ms` : '';
    label.textContent = `#${msg.seq} [${msg.protocol}] ${msg.summary}${latency}`;
    label.style.insetInlineStart = `${Math.min(leftPct + 0.6, 58)}%`;
    track.appendChild(label);

    btn.appendChild(track);
    btn.addEventListener('click', () => onSelectMessage(msg, true));
    return btn;
  });

  rowsEl.replaceChildren(...nodes);
}

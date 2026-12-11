import { appState, applySnapshot, upsertCloudEvent, upsertFlowMessage } from './state.js';
import { clearAll, connectSse, fetchState } from './api.js';
import { renderTopology } from './topology.js';
import { renderSequence } from './sequence.js';
import { renderTables } from './tables.js';

function renderAll() {
  renderTopology();
  renderSequence();
  renderTables();
}

async function refresh() {
  const snap = await fetchState();
  applySnapshot(snap);
  renderAll();
}

function setupControls() {
  document.getElementById('btn-refresh').addEventListener('click', () => {
    refresh().catch(() => {});
  });

  document.getElementById('btn-clear').addEventListener('click', async () => {
    await clearAll();
    await refresh();
  });

  document.getElementById('trace-select').addEventListener('change', (ev) => {
    appState.selectedTrace = ev.target.value;
    renderTopology();
    renderSequence();
  });

  document.getElementById('topic-filter').addEventListener('change', (ev) => {
    appState.selectedTopic = ev.target.value;
    renderTables();
  });

  document.querySelectorAll('.tab').forEach((btn) => {
    btn.addEventListener('click', () => {
      const target = btn.dataset.tab;
      document.querySelectorAll('.tab').forEach((t) => {
        const active = t === btn;
        t.classList.toggle('active', active);
        t.setAttribute('aria-selected', String(active));
      });
      document.querySelectorAll('.tab-pane').forEach((pane) => {
        pane.classList.toggle('active', pane.id === `pane-${target}`);
      });
    });
  });
}

async function init() {
  setupControls();
  await refresh();

  const statusBadge = document.getElementById('sse-status');
  connectSse(
    (update) => {
      if (update.event_type === 'flow') {
        upsertFlowMessage(update.data);
      } else if (update.event_type === 'cloud_event') {
        upsertCloudEvent(update.data);
      } else if (update.event_type === 'topics') {
        appState.topics = update.data;
      }
      renderAll();
    },
    (label, ok) => {
      statusBadge.textContent = label;
      statusBadge.className = `badge ${ok ? 'badge-live' : 'badge-warn'}`;
    },
  );
}

init().catch((err) => {
  console.error('Failed to initialize Chronos Flow Inspector:', err);
});

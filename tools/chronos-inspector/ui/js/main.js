import {
  appState,
  applySnapshot,
  clearSelectedNode,
  upsertCloudEvent,
  upsertFlowMessage,
} from './state.js';
import { clearAll, connectSse, fetchConsumerGroups, fetchState } from './api.js';
import { renderTopology, setTopologyNodeChangeHandler } from './topology.js';
import { renderSequence } from './sequence.js';
import { renderTables } from './tables.js';

function renderAll() {
  renderTopology();
  renderSequence();
  renderTables();
}

async function refreshConsumerGroups() {
  try {
    const res = await fetchConsumerGroups();
    appState.consumerGroups = res.groups || [];
    appState.groupsLoaded = true;
    appState.groupsError = res.kafka_enabled === false
      ? 'Kafka observer is disabled (set CHRONOS_KAFKA_BROKERS to inspect consumer groups).'
      : null;
  } catch (err) {
    appState.groupsLoaded = true;
    appState.groupsError = `Failed to load consumer groups: ${err.message}`;
  }
  renderTables();
}

async function refresh() {
  const snap = await fetchState();
  applySnapshot(snap);
  renderAll();
  if (appState.activeTab === 'groups' || appState.groupsLoaded) {
    await refreshConsumerGroups();
  }
}

function setupControls() {
  setTopologyNodeChangeHandler(() => renderAll());

  document.getElementById('btn-refresh').addEventListener('click', () => {
    refresh().catch(() => {});
  });

  document.getElementById('btn-clear').addEventListener('click', async () => {
    clearSelectedNode();
    await clearAll();
    await refresh();
  });

  for (const id of ['topo-node-filter', 'seq-node-filter']) {
    const pill = document.getElementById(id);
    if (pill) {
      pill.addEventListener('click', () => {
        clearSelectedNode();
        renderAll();
      });
    }
  }

  document.getElementById('trace-select').addEventListener('change', (ev) => {
    appState.selectedTrace = ev.target.value;
    renderTopology();
    renderSequence();
  });

  document.getElementById('topic-filter').addEventListener('change', (ev) => {
    appState.selectedTopic = ev.target.value;
    renderTables();
  });

  document.getElementById('search-input').addEventListener('input', (ev) => {
    appState.searchQuery = ev.target.value;
    renderTables();
  });

  const dlqBtn = document.getElementById('btn-dlq-only');
  dlqBtn.addEventListener('click', () => {
    appState.dlqOnly = !appState.dlqOnly;
    dlqBtn.setAttribute('aria-pressed', String(appState.dlqOnly));
    renderTables();
  });

  const errBtn = document.getElementById('btn-errors-only');
  errBtn.addEventListener('click', () => {
    appState.errorsOnly = !appState.errorsOnly;
    errBtn.setAttribute('aria-pressed', String(appState.errorsOnly));
    renderTables();
  });

  document.querySelectorAll('.tab').forEach((btn) => {
    btn.addEventListener('click', () => {
      const target = btn.dataset.tab;
      appState.activeTab = target;
      document.querySelectorAll('.tab').forEach((t) => {
        const active = t === btn;
        t.classList.toggle('active', active);
        t.setAttribute('aria-selected', String(active));
      });
      document.querySelectorAll('.tab-pane').forEach((pane) => {
        pane.classList.toggle('active', pane.id === `pane-${target}`);
      });
      if (target === 'groups') {
        refreshConsumerGroups().catch(() => {});
      }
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

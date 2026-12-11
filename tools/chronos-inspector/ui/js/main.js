import {
  appState,
  applySnapshot,
  clearSelectedNode,
  upsertCloudEvent,
  upsertFlowMessage,
} from './state.js';
import { clearAll, connectSse, fetchConsumerGroups, fetchState } from './api.js';
import { initDrawer } from './inspector.js';
import { renderTopology, setTopologyNodeChangeHandler } from './topology.js';
import { renderSequence } from './sequence.js';
import { renderTables } from './tables.js';
import {
  ensureTopicSelected,
  initPublishDialog,
  loadInspectedTopicMessages,
  renderTopicDetailPane,
  renderTopicsSidebar,
  selectTopicForInspection,
} from './topics.js';

function renderAll() {
  renderTopology();
  renderSequence();
  renderTables();
  renderTopicsSidebar();
  if (appState.activeView === 'topics') {
    renderTopicDetailPane();
  }
}

function switchView(view) {
  appState.activeView = view;
  document.querySelectorAll('.nav-item').forEach((btn) => {
    const active = btn.dataset.view === view;
    btn.setAttribute('aria-selected', String(active));
  });
  document.querySelectorAll('.view-panel').forEach((panel) => {
    panel.hidden = panel.id !== `view-${view}`;
  });

  if (view === 'topics') {
    ensureTopicSelected().catch(() => {});
  } else if (view === 'groups') {
    refreshConsumerGroups().catch(() => {});
  }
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
  if (appState.activeView === 'topics') {
    await ensureTopicSelected();
    if (appState.inspectedTopic) {
      await loadInspectedTopicMessages();
    }
  }
  if (appState.activeView === 'groups' || appState.groupsLoaded) {
    await refreshConsumerGroups();
  }
}

function setupControls() {
  initDrawer();
  initPublishDialog();
  setTopologyNodeChangeHandler(() => renderAll());

  // Topbar actions
  document.getElementById('btn-refresh').addEventListener('click', () => {
    refresh().catch(() => {});
  });

  document.getElementById('btn-clear').addEventListener('click', async () => {
    clearSelectedNode();
    await clearAll();
    await refresh();
  });

  // Left sidebar workspace navigation
  document.querySelectorAll('.nav-item').forEach((btn) => {
    btn.addEventListener('click', () => switchView(btn.dataset.view));
  });

  // Topology node filter pills + jump to Topic Inspector
  for (const id of ['topo-node-filter', 'seq-node-filter']) {
    const pill = document.getElementById(id);
    if (pill) {
      pill.addEventListener('click', () => {
        clearSelectedNode();
        renderAll();
      });
    }
  }

  document.getElementById('btn-inspect-selected-topic').addEventListener('click', () => {
    if (appState.selectedNode && appState.selectedNode.startsWith('kafka:')) {
      const topicName = appState.selectedNode.slice('kafka:'.length);
      switchView('topics');
      selectTopicForInspection(topicName).catch(() => {});
    }
  });

  document.getElementById('trace-select').addEventListener('change', (ev) => {
    appState.selectedTrace = ev.target.value;
    renderTopology();
    renderSequence();
  });

  // Sync "Show Test Topics" toggles between Topology & Topics views
  const toggleTestTopics = () => {
    appState.showTestTopics = !appState.showTestTopics;
    for (const id of ['btn-show-test-topics', 'btn-topics-show-test']) {
      const btn = document.getElementById(id);
      if (btn) btn.setAttribute('aria-pressed', String(appState.showTestTopics));
    }
    renderTopology();
    renderTopicsSidebar();
  };
  document.getElementById('btn-show-test-topics').addEventListener('click', toggleTestTopics);
  document.getElementById('btn-topics-show-test').addEventListener('click', toggleTestTopics);

  // Topics & Messages workspace controls
  document.getElementById('topics-search').addEventListener('input', (ev) => {
    appState.topicsSearch = ev.target.value;
    renderTopicsSidebar();
  });

  const topicsDlqBtn = document.getElementById('btn-topics-dlq-only');
  topicsDlqBtn.addEventListener('click', () => {
    appState.topicsDlqOnly = !appState.topicsDlqOnly;
    topicsDlqBtn.setAttribute('aria-pressed', String(appState.topicsDlqOnly));
    renderTopicsSidebar();
  });

  document.getElementById('topic-msg-search').addEventListener('input', (ev) => {
    appState.topicMsgSearch = ev.target.value;
    renderTopicDetailPane();
  });

  document.getElementById('topic-msg-limit').addEventListener('change', (ev) => {
    appState.topicMsgLimit = Number(ev.target.value) || 50;
    loadInspectedTopicMessages().catch(() => {});
  });

  document.getElementById('btn-reload-topic').addEventListener('click', () => {
    loadInspectedTopicMessages().catch(() => {});
  });

  // Live Stream subtabs & filters
  document.querySelectorAll('.subtab').forEach((btn) => {
    btn.addEventListener('click', () => {
      const target = btn.dataset.subtab;
      appState.activeStreamTab = target;
      document.querySelectorAll('.subtab').forEach((t) => {
        t.setAttribute('aria-selected', String(t === btn));
      });
      document.getElementById('pane-cloudevents').hidden = target !== 'cloudevents';
      document.getElementById('pane-messages').hidden = target !== 'messages';
    });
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

  // Consumer Groups reload
  document.getElementById('btn-reload-groups').addEventListener('click', () => {
    refreshConsumerGroups().catch(() => {});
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
  console.error('Failed to initialize Chronos Inspector:', err);
});

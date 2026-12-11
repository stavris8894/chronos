import { appState } from './state.js';
import { fetchTopicMessages, publishTopicMessage } from './api.js';
import { inspectTopicMessage } from './inspector.js';

let browseRequestId = 0;
let publishDialogInitialized = false;

export function renderTopicsSidebar() {
  const list = document.getElementById('topic-list');
  if (!list) return;

  const query = appState.topicsSearch.trim().toLowerCase();
  const sorted = [...appState.topics].sort((a, b) => {
    // Show non-test application topics first, then test topics alphabetically
    const aTest = a.name.startsWith('chronos.test.');
    const bTest = b.name.startsWith('chronos.test.');
    if (aTest !== bTest) return aTest ? 1 : -1;
    return a.name.localeCompare(b.name);
  });

  const filtered = sorted.filter((t) => {
    if (!appState.showTestTopics && t.name.startsWith('chronos.test.') && t.name !== appState.inspectedTopic) {
      return false;
    }
    if (appState.topicsDlqOnly && !t.is_dlq) return false;
    if (query && !t.name.toLowerCase().includes(query)) return false;
    return true;
  });

  if (!filtered.length) {
    list.innerHTML = '<li class="empty-state">No Kafka topics match the filter.</li>';
    return;
  }

  list.innerHTML = '';
  for (const topic of filtered) {
    const li = document.createElement('li');
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = `topic-list-btn${topic.is_dlq ? ' is-dlq' : ''}`;
    if (appState.inspectedTopic === topic.name) {
      btn.setAttribute('aria-current', 'true');
    }

    const nameRow = document.createElement('span');
    nameRow.className = 'topic-name';
    nameRow.textContent = topic.name;
    if (topic.is_dlq) {
      const badge = document.createElement('span');
      badge.className = 'badge-dlq';
      badge.textContent = 'DLQ';
      nameRow.appendChild(badge);
    }

    const sub = document.createElement('span');
    sub.className = 'topic-submeta';
    sub.innerHTML = `<span>${topic.partitions} partitions</span><span>${topic.message_count} seen</span>`;

    btn.append(nameRow, sub);
    btn.addEventListener('click', () => {
      selectTopicForInspection(topic.name);
    });
    li.appendChild(btn);
    list.appendChild(li);
  }
}

export async function selectTopicForInspection(topicName, { keepPartition = false } = {}) {
  appState.inspectedTopic = topicName;
  if (!keepPartition) {
    appState.inspectedPartition = null;
  }
  renderTopicsSidebar();
  await loadInspectedTopicMessages();
}

export async function ensureTopicSelected() {
  if (appState.inspectedTopic) {
    if (!appState.topicBrowseData && !appState.topicBrowseLoading) {
      await loadInspectedTopicMessages();
    }
    return;
  }
  if (!appState.topics.length) return;

  const preferred =
    appState.topics.find((t) => !t.name.startsWith('chronos.test.')) || appState.topics[0];
  if (preferred) {
    await selectTopicForInspection(preferred.name);
  }
}

export async function loadInspectedTopicMessages() {
  const topic = appState.inspectedTopic;
  if (!topic) {
    renderTopicDetailPane();
    return;
  }

  const reqId = ++browseRequestId;
  appState.topicBrowseLoading = true;
  appState.topicBrowseError = null;
  renderTopicDetailPane();

  try {
    const data = await fetchTopicMessages(topic, {
      partition: appState.inspectedPartition,
      limit: appState.topicMsgLimit,
    });
    if (reqId !== browseRequestId) return;
    appState.topicBrowseData = data;
    appState.topicBrowseLoading = false;
    appState.topicBrowseError = null;
  } catch (err) {
    if (reqId !== browseRequestId) return;
    appState.topicBrowseLoading = false;
    appState.topicBrowseError = err.message;
  }

  renderTopicDetailPane();
}

export function renderTopicDetailPane() {
  const titleEl = document.getElementById('selected-topic-title');
  const dlqBadge = document.getElementById('selected-topic-dlq-badge');
  const metaEl = document.getElementById('selected-topic-meta');
  const publishBtn = document.getElementById('btn-publish-topic');
  const reloadBtn = document.getElementById('btn-reload-topic');
  const strip = document.getElementById('partition-strip');
  const tbody = document.getElementById('topic-messages-tbody');

  const topic = appState.inspectedTopic;
  if (!topic) {
    titleEl.textContent = 'Select a topic to inspect messages';
    dlqBadge.hidden = true;
    metaEl.textContent = 'Choose any topic from the left list to browse partition watermarks and messages';
    if (publishBtn) publishBtn.disabled = true;
    reloadBtn.disabled = true;
    strip.innerHTML = '';
    tbody.innerHTML =
      '<tr><td colspan="6" class="empty-state">Select a topic to load its messages from Kafka.</td></tr>';
    return;
  }

  titleEl.textContent = topic;
  if (publishBtn) publishBtn.disabled = false;
  reloadBtn.disabled = appState.topicBrowseLoading;

  const data = appState.topicBrowseData;
  const isSameTopic = data && data.topic === topic;

  if (appState.topicBrowseLoading && !isSameTopic) {
    dlqBadge.hidden = !topic.endsWith('.dlq');
    metaEl.textContent = 'Querying Kafka broker for partition watermarks and messages...';
    strip.innerHTML = '';
    tbody.innerHTML =
      '<tr><td colspan="6" class="empty-state">Loading messages from Kafka...</td></tr>';
    return;
  }

  if (appState.topicBrowseError) {
    dlqBadge.hidden = !topic.endsWith('.dlq');
    metaEl.textContent = `Error: ${appState.topicBrowseError}`;
    strip.innerHTML = '';
    tbody.innerHTML = `<tr><td colspan="6" class="empty-state">Failed to browse topic: ${escapeHtml(appState.topicBrowseError)}</td></tr>`;
    return;
  }

  if (!isSameTopic) return;

  dlqBadge.hidden = !data.is_dlq;
  const partCount = data.partitions ? data.partitions.length : 0;
  metaEl.textContent = `${partCount} partitions · ${data.total_messages} total retained messages · showing ${data.messages.length}${appState.topicBrowseLoading ? ' (reloading...)' : ''}`;

  // Render clickable partition chips
  strip.innerHTML = '';
  const allChip = document.createElement('button');
  allChip.type = 'button';
  allChip.className = 'partition-chip';
  allChip.setAttribute('aria-pressed', String(appState.inspectedPartition === null));
  allChip.innerHTML = `All <span class="chip-count">(${data.total_messages})</span>`;
  allChip.addEventListener('click', () => {
    appState.inspectedPartition = null;
    loadInspectedTopicMessages();
  });
  strip.appendChild(allChip);

  for (const p of data.partitions || []) {
    const chip = document.createElement('button');
    chip.type = 'button';
    chip.className = 'partition-chip';
    chip.setAttribute('aria-pressed', String(appState.inspectedPartition === p.partition));
    chip.title = `Partition ${p.partition} · offsets ${p.low_offset}..${p.high_offset} · leader broker ${p.leader}`;
    chip.innerHTML = `P${p.partition} <span class="chip-count">(${p.message_count})</span>`;
    chip.addEventListener('click', () => {
      appState.inspectedPartition = appState.inspectedPartition === p.partition ? null : p.partition;
      loadInspectedTopicMessages();
    });
    strip.appendChild(chip);
  }

  // Filter & render messages table
  const query = appState.topicMsgSearch.trim().toLowerCase();
  const rows = (data.messages || []).filter((m) => {
    if (!query) return true;
    const hay = [
      m.partition_key,
      m.ce_type,
      m.ce_id,
      m.ce_source,
      m.correlation_id,
      m.data_preview,
      m.dlq_error_reason,
    ]
      .filter(Boolean)
      .join(' ')
      .toLowerCase();
    return hay.includes(query);
  });

  if (!rows.length) {
    const msg =
      data.total_messages === 0
        ? 'This topic currently has 0 messages.'
        : 'No messages match the current partition or search filter.';
    tbody.innerHTML = `<tr><td colspan="6" class="empty-state">${msg}</td></tr>`;
    return;
  }

  tbody.innerHTML = '';
  for (const m of rows) {
    const tr = document.createElement('tr');
    if (m.is_dlq) tr.className = 'row-dlq';
    tr.addEventListener('click', () => inspectTopicMessage(m));

    const time = m.timestamp ? m.timestamp.slice(11, 23) : '—';
    const shortType = m.ce_type ? m.ce_type.split('.').slice(-2).join('.') : '—';

    const tdPart = document.createElement('td');
    tdPart.className = 'mono tabular';
    tdPart.textContent = `p${m.partition} @ ${m.offset}`;

    const tdTime = document.createElement('td');
    tdTime.className = 'mono tabular';
    tdTime.textContent = time;

    const tdKey = document.createElement('td');
    tdKey.className = 'mono';
    tdKey.textContent = m.partition_key || '(null)';

    const tdType = document.createElement('td');
    const pill = document.createElement('span');
    pill.className = m.is_dlq ? 'pill pill-error' : 'pill';
    pill.textContent = shortType;
    pill.title = m.ce_type || '';
    tdType.appendChild(pill);

    const tdSource = document.createElement('td');
    tdSource.className = 'mono';
    tdSource.textContent = m.ce_source || '—';

    const tdPreview = document.createElement('td');
    tdPreview.className = 'cell-preview';
    tdPreview.textContent = m.data_preview || '<empty>';
    tdPreview.title = m.data_preview || '';

    tr.append(tdPart, tdTime, tdKey, tdType, tdSource, tdPreview);
    tbody.appendChild(tr);
  }
}

export function initPublishDialog() {
  if (publishDialogInitialized) return;
  publishDialogInitialized = true;

  const dialog = document.getElementById('publish-dialog');
  const openBtn = document.getElementById('btn-publish-topic');
  const cancelBtn = document.getElementById('btn-publish-cancel');
  const form = document.getElementById('publish-form');
  const modeSelect = document.getElementById('publish-mode');
  const ceFields = document.getElementById('publish-ce-fields');
  const topicLabel = document.getElementById('publish-dialog-topic');
  const payloadEl = document.getElementById('publish-payload');
  const feedbackEl = document.getElementById('publish-feedback');
  const submitBtn = document.getElementById('btn-publish-submit');

  if (!dialog || !openBtn || !form) return;

  // Fallback light-dismiss for browsers without <dialog closedby="any"> (e.g. Safari)
  if (!('closedBy' in HTMLDialogElement.prototype)) {
    dialog.addEventListener('click', (event) => {
      if (event.target !== dialog) return;
      const rect = dialog.getBoundingClientRect();
      const isDialogContent =
        rect.top <= event.clientY &&
        event.clientY <= rect.top + rect.height &&
        rect.left <= event.clientX &&
        event.clientX <= rect.left + rect.width;
      if (!isDialogContent) {
        dialog.close();
      }
    });
  }

  const syncModeFields = () => {
    if (ceFields && modeSelect) {
      ceFields.hidden = modeSelect.value === 'raw';
    }
  };

  if (modeSelect) {
    modeSelect.addEventListener('change', syncModeFields);
  }

  openBtn.addEventListener('click', () => {
    const topic = appState.inspectedTopic;
    if (!topic) return;
    topicLabel.textContent = `Target topic: ${topic}`;
    feedbackEl.className = 'replay-feedback';
    feedbackEl.textContent = '';
    if (!payloadEl.value.trim()) {
      payloadEl.value = '{\n  "hello": "chronos"\n}';
    }
    syncModeFields();
    if (!dialog.open) {
      dialog.showModal();
    }
  });

  if (cancelBtn) {
    cancelBtn.addEventListener('click', () => dialog.close());
  }

  form.addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const topic = appState.inspectedTopic;
    if (!topic) return;

    const mode = modeSelect ? modeSelect.value : 'cloudevent';
    const optionalVal = (id) => {
      const el = document.getElementById(id);
      const val = el ? el.value.trim() : '';
      return val || null;
    };

    submitBtn.disabled = true;
    submitBtn.textContent = 'Publishing...';
    feedbackEl.className = 'replay-feedback';
    feedbackEl.textContent = '';

    try {
      const result = await publishTopicMessage(topic, {
        mode,
        partition_key: optionalVal('publish-partition-key'),
        ce_type: mode === 'cloudevent' ? optionalVal('publish-ce-type') : null,
        ce_source: mode === 'cloudevent' ? optionalVal('publish-ce-source') : null,
        ce_subject: mode === 'cloudevent' ? optionalVal('publish-ce-subject') : null,
        correlation_id: mode === 'cloudevent' ? optionalVal('publish-correlation-id') : null,
        payload: payloadEl.value,
      });

      const ceSuffix = result.ce_id ? ` · ce_id=${result.ce_id}` : '';
      feedbackEl.className = 'replay-feedback ok';
      feedbackEl.textContent = `Published to ${result.topic} (partition ${result.partition} @ offset ${result.offset})${ceSuffix}`;
      await loadInspectedTopicMessages();
    } catch (err) {
      feedbackEl.className = 'replay-feedback err';
      feedbackEl.textContent = `Publish failed: ${err.message}`;
    } finally {
      submitBtn.disabled = false;
      submitBtn.textContent = 'Publish to Kafka';
    }
  });
}

function escapeHtml(str) {
  return String(str ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;');
}

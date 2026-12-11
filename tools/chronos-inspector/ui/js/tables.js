import { appState } from './state.js';
import { inspectCloudEvent, inspectFlowMessage } from './inspector.js';

export function renderTables() {
  renderTraceSelector();
  renderTopicFilter();
  renderCloudEventsTable();
  renderTopicsTable();
  renderMessagesTable();

  document.getElementById('ce-count').textContent = String(appState.cloudevents.length);
  document.getElementById('topics-count').textContent = String(appState.topics.length);
  document.getElementById('msg-count').textContent = String(appState.messages.length);

  const uniqueTraces = new Set(appState.messages.map((m) => m.correlation_id)).size;
  document.getElementById('counts-pill').textContent =
    `${appState.nodes.length} nodes · ${appState.topics.length} topics · ${uniqueTraces} traces`;
  document.getElementById('kafka-status').textContent = appState.kafkaBrokers
    ? `Kafka: ${appState.kafkaBrokers}`
    : 'Kafka: disabled';
}

function renderTraceSelector() {
  const select = document.getElementById('trace-select');
  const current = appState.selectedTrace;
  const traces = [];
  for (let i = appState.messages.length - 1; i >= 0; i -= 1) {
    const cid = appState.messages[i].correlation_id;
    if (cid && !traces.includes(cid)) traces.push(cid);
  }

  select.innerHTML = '<option value="all">All Recent Traces</option>';
  for (const cid of traces.slice(0, 50)) {
    const opt = document.createElement('option');
    opt.value = cid;
    opt.textContent = cid;
    select.appendChild(opt);
  }
  select.value = traces.includes(current) ? current : 'all';
}

function renderTopicFilter() {
  const select = document.getElementById('topic-filter');
  const current = appState.selectedTopic;
  select.innerHTML = '<option value="all">All Topics</option>';
  for (const t of appState.topics) {
    const opt = document.createElement('option');
    opt.value = t.name;
    opt.textContent = `${t.name} (${t.partitions}p)`;
    select.appendChild(opt);
  }
  select.value = appState.topics.some((t) => t.name === current) ? current : 'all';
}

function renderCloudEventsTable() {
  const tbody = document.getElementById('ce-tbody');
  const items = appState.cloudevents
    .filter((ce) => appState.selectedTopic === 'all' || ce.topic === appState.selectedTopic)
    .slice()
    .reverse();

  if (!items.length) {
    tbody.innerHTML = '<tr><td colspan="7" class="empty-state">No Kafka CloudEvents observed yet.</td></tr>';
    return;
  }

  tbody.innerHTML = '';
  for (const ce of items) {
    const tr = document.createElement('tr');
    tr.addEventListener('click', () => inspectCloudEvent(ce));
    const time = ce.observed_at ? ce.observed_at.slice(11, 23) : '—';
    const cells = [
      time,
      ce.topic,
      `p${ce.partition} @ ${ce.offset}`,
      ce.partition_key || '(unordered)',
      ce.ce_type,
      ce.ce_source,
      ce.correlation_id || '—',
    ];
    for (const text of cells) {
      const td = document.createElement('td');
      td.textContent = text;
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
}

function renderTopicsTable() {
  const tbody = document.getElementById('topics-tbody');
  if (!appState.topics.length) {
    tbody.innerHTML = '<tr><td colspan="4" class="empty-state">No Kafka topics discovered yet.</td></tr>';
    return;
  }

  tbody.innerHTML = '';
  for (const topic of appState.topics) {
    const tr = document.createElement('tr');
    tr.innerHTML = `
      <td><code>${escapeHtml(topic.name)}</code></td>
      <td>${topic.partitions}</td>
      <td><span class="pill ${topic.subscribed ? 'pill-green' : ''}">${topic.subscribed ? 'Subscribed' : 'Ignored'}</span></td>
      <td>${topic.message_count}</td>
    `;
    tbody.appendChild(tr);
  }
}

function renderMessagesTable() {
  const tbody = document.getElementById('msg-tbody');
  const items = appState.messages.slice().reverse();
  if (!items.length) {
    tbody.innerHTML = '<tr><td colspan="6" class="empty-state">No trace hops captured yet.</td></tr>';
    return;
  }

  tbody.innerHTML = '';
  for (const msg of items) {
    const tr = document.createElement('tr');
    tr.addEventListener('click', () => inspectFlowMessage(msg));
    const pillClass =
      msg.kind === 'error'
        ? 'pill pill-error'
        : msg.kind === 'compensate'
          ? 'pill pill-compensate'
          : 'pill';

    tr.innerHTML = `
      <td>#${msg.seq}</td>
      <td><code>${escapeHtml(msg.correlation_id)}</code></td>
      <td><code>${escapeHtml(msg.from)} -&gt; ${escapeHtml(msg.to)}</code></td>
      <td><span class="${pillClass}">${escapeHtml(msg.protocol)}</span></td>
      <td>${escapeHtml(msg.summary)}</td>
      <td>${msg.duration_ms != null ? `${msg.duration_ms} ms` : '—'}</td>
    `;
    tbody.appendChild(tr);
  }
}

function escapeHtml(str) {
  return String(str ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;');
}

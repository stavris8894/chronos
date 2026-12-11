import { appState } from './state.js';
import {
  inspectCloudEvent,
  inspectConsumerGroup,
  inspectFlowMessage,
  inspectTopicDetails,
} from './inspector.js';

export function renderTables() {
  renderTraceSelector();
  renderTopicFilter();
  const ceVisible = renderCloudEventsTable();
  renderTopicsTable();
  renderConsumerGroupsTable();
  const msgVisible = renderMessagesTable();

  document.getElementById('ce-count').textContent = String(ceVisible);
  document.getElementById('topics-count').textContent = String(appState.topics.length);
  document.getElementById('groups-count').textContent = String(appState.consumerGroups.length);
  document.getElementById('msg-count').textContent = String(msgVisible);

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
    opt.textContent = `${t.name} (${t.partitions}p)${t.is_dlq ? ' [DLQ]' : ''}`;
    select.appendChild(opt);
  }
  select.value = appState.topics.some((t) => t.name === current) ? current : 'all';
}

function renderCloudEventsTable() {
  const tbody = document.getElementById('ce-tbody');
  const query = appState.searchQuery.trim().toLowerCase();

  const items = appState.cloudevents
    .filter((ce) => {
      if (appState.selectedTopic !== 'all' && ce.topic !== appState.selectedTopic) return false;
      if (appState.dlqOnly && !ce.is_dlq) return false;
      if (appState.errorsOnly && !(ce.is_dlq || ce.dlq_error_reason)) return false;
      if (query) {
        const haystack = [
          ce.partition_key,
          ce.ce_type,
          ce.ce_id,
          ce.correlation_id,
          ce.topic,
          ce.ce_source,
          ce.dlq_error_reason,
          ce.dlq_original_topic,
        ]
          .filter(Boolean)
          .join(' ')
          .toLowerCase();
        if (!haystack.includes(query)) return false;
      }
      return true;
    })
    .slice()
    .reverse();

  if (!items.length) {
    tbody.innerHTML =
      '<tr><td colspan="7" class="empty-state">No Kafka CloudEvents match the current filters.</td></tr>';
    return 0;
  }

  tbody.innerHTML = '';
  for (const ce of items) {
    const tr = document.createElement('tr');
    if (ce.is_dlq) tr.className = 'row-dlq';
    tr.addEventListener('click', () => inspectCloudEvent(ce));
    const time = ce.observed_at ? ce.observed_at.slice(11, 23) : '—';

    const tdTime = document.createElement('td');
    tdTime.textContent = time;

    const tdTopic = document.createElement('td');
    const topicCode = document.createElement('code');
    topicCode.textContent = ce.topic;
    tdTopic.appendChild(topicCode);
    if (ce.is_dlq) {
      const dlqBadge = document.createElement('span');
      dlqBadge.className = 'badge-dlq';
      dlqBadge.textContent = 'DLQ';
      tdTopic.appendChild(dlqBadge);
    }

    const rest = [
      `p${ce.partition} @ ${ce.offset}`,
      ce.partition_key || '(unordered)',
      ce.ce_type,
      ce.ce_source,
      ce.correlation_id || '—',
    ];

    tr.append(tdTime, tdTopic);
    for (const text of rest) {
      const td = document.createElement('td');
      td.textContent = text;
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
  return items.length;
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
    if (topic.is_dlq) tr.className = 'row-dlq';
    tr.addEventListener('click', () => inspectTopicDetails(topic.name));
    tr.innerHTML = `
      <td><code>${escapeHtml(topic.name)}</code>${topic.is_dlq ? '<span class="badge-dlq">DLQ</span>' : ''}</td>
      <td>${topic.partitions}</td>
      <td><span class="pill ${topic.subscribed ? 'pill-green' : ''}">${topic.subscribed ? 'Subscribed' : 'Ignored'}</span></td>
      <td>${topic.message_count}</td>
    `;
    tbody.appendChild(tr);
  }
}

function renderConsumerGroupsTable() {
  const tbody = document.getElementById('groups-tbody');
  if (appState.groupsError) {
    tbody.innerHTML = `<tr><td colspan="4" class="empty-state">${escapeHtml(appState.groupsError)}</td></tr>`;
    return;
  }
  if (!appState.groupsLoaded) {
    tbody.innerHTML =
      '<tr><td colspan="4" class="empty-state">Select this tab or click Refresh to query Kafka consumer groups.</td></tr>';
    return;
  }
  if (!appState.consumerGroups.length) {
    tbody.innerHTML =
      '<tr><td colspan="4" class="empty-state">No active Kafka consumer groups found.</td></tr>';
    return;
  }

  tbody.innerHTML = '';
  for (const group of appState.consumerGroups) {
    const tr = document.createElement('tr');
    tr.addEventListener('click', () => inspectConsumerGroup(group));

    const stateLower = (group.state || '').toLowerCase();
    const pillClass =
      stateLower === 'stable'
        ? 'pill pill-green'
        : stateLower === 'empty'
          ? 'pill'
          : 'pill pill-compensate';

    const members = group.members || [];
    const memberSummary = members.length
      ? `${members.length} (${members.map((m) => m.client_id || m.id).slice(0, 3).join(', ')}${members.length > 3 ? ', ...' : ''})`
      : '0';

    tr.innerHTML = `
      <td><code>${escapeHtml(group.name)}</code></td>
      <td><span class="${pillClass}">${escapeHtml(group.state || 'Unknown')}</span></td>
      <td>${escapeHtml(group.protocol_type || '—')}</td>
      <td>${escapeHtml(memberSummary)}</td>
    `;
    tbody.appendChild(tr);
  }
}

function renderMessagesTable() {
  const tbody = document.getElementById('msg-tbody');
  const query = appState.searchQuery.trim().toLowerCase();
  const selectedNode = appState.selectedNode;

  const items = appState.messages
    .filter((msg) => {
      if (selectedNode && msg.from !== selectedNode && msg.to !== selectedNode) return false;
      if (
        appState.dlqOnly &&
        !(
          msg.protocol === 'DLQ' ||
          (msg.to && msg.to.endsWith('.dlq')) ||
          (msg.from && msg.from.endsWith('.dlq'))
        )
      ) {
        return false;
      }
      if (appState.errorsOnly && msg.kind !== 'error' && msg.kind !== 'compensate') return false;
      if (query) {
        const haystack = [
          msg.correlation_id,
          msg.from,
          msg.to,
          msg.protocol,
          msg.summary,
          msg.service,
          msg.kind,
        ]
          .filter(Boolean)
          .join(' ')
          .toLowerCase();
        if (!haystack.includes(query)) return false;
      }
      return true;
    })
    .slice()
    .reverse();

  if (!items.length) {
    tbody.innerHTML =
      '<tr><td colspan="6" class="empty-state">No trace hops match the current filters.</td></tr>';
    return 0;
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
  return items.length;
}

function escapeHtml(str) {
  return String(str ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;');
}

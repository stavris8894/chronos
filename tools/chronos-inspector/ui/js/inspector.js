import { fetchTopicDetails, replayDlqMessage } from './api.js';

export function inspectFlowMessage(msg) {
  const meta = document.getElementById('inspector-meta');
  const body = document.getElementById('inspector-body');
  meta.textContent = `Hop #${msg.seq} · ${msg.from} -> ${msg.to}`;

  body.innerHTML = '';
  const dl = buildKeyValueList([
    ['Correlation ID', msg.correlation_id || '—'],
    ['Traceparent', msg.traceparent || '—'],
    ['Service', msg.service || '—'],
    ['Route', `${msg.from} -> ${msg.to}`],
    ['Protocol / Kind', `${msg.protocol} / ${msg.kind}`],
    ['Summary', msg.summary || '—'],
    ['Duration', msg.duration_ms != null ? `${msg.duration_ms} ms` : '—'],
    ['Timestamp', msg.timestamp || '—'],
  ]);

  const pre = document.createElement('pre');
  pre.className = 'json-block';
  pre.textContent = JSON.stringify(msg.payload ?? {}, null, 2);

  body.append(dl, pre);
}

export function inspectCloudEvent(ce) {
  const meta = document.getElementById('inspector-meta');
  const body = document.getElementById('inspector-body');
  meta.textContent = `${ce.is_dlq ? 'DLQ ' : ''}CloudEvent · ${ce.topic} p${ce.partition}@${ce.offset}`;

  body.innerHTML = '';

  const isDlq = Boolean(ce.is_dlq || ce.dlq_original_topic || ce.dlq_error_reason);
  if (isDlq) {
    body.appendChild(buildDlqCard(ce));
  }

  const dl = buildKeyValueList([
    ['Topic', `${ce.topic} (partition ${ce.partition}, offset ${ce.offset})`],
    ['Partition Key', ce.partition_key || '(unordered / NULL)'],
    ['CE ID', ce.ce_id || '—'],
    ['CE Type', ce.ce_type || '—'],
    ['CE Source', ce.ce_source || '—'],
    ['CE Subject', ce.ce_subject || '—'],
    ['Correlation ID', ce.correlation_id || '—'],
    ['Traceparent', ce.traceparent || '—'],
    ['Data Preview', `${ce.data_preview} (${ce.payload_bytes} B)`],
  ]);

  const pre = document.createElement('pre');
  pre.className = 'json-block';
  pre.textContent = JSON.stringify(ce.attributes ?? {}, null, 2);

  body.append(dl, pre);
}

export async function inspectTopicDetails(topicName) {
  const meta = document.getElementById('inspector-meta');
  const body = document.getElementById('inspector-body');
  meta.textContent = `Topic · ${topicName}`;
  body.innerHTML = '<div class="empty-state">Fetching partition watermarks from Kafka...</div>';

  try {
    const details = await fetchTopicDetails(topicName);
    meta.textContent = `Topic · ${details.topic} (${details.partition_count}p)`;
    body.innerHTML = '';

    const dl = buildKeyValueList([
      ['Topic', details.topic],
      ['Type', details.is_dlq ? 'Dead-Letter Queue (DLQ)' : 'Standard Topic'],
      ['Partitions', String(details.partition_count)],
      ['Total Messages', String(details.total_messages)],
    ]);

    const table = document.createElement('table');
    table.className = 'data-table mini-table';
    table.innerHTML = `
      <thead>
        <tr>
          <th>Partition</th>
          <th>Low Offset</th>
          <th>High Offset</th>
          <th>Messages</th>
          <th>Leader</th>
        </tr>
      </thead>
    `;
    const tbody = document.createElement('tbody');
    if (!details.partitions || !details.partitions.length) {
      const tr = document.createElement('tr');
      const td = document.createElement('td');
      td.colSpan = 5;
      td.className = 'empty-state';
      td.textContent = 'No partitions reported.';
      tr.appendChild(td);
      tbody.appendChild(tr);
    } else {
      for (const p of details.partitions) {
        const tr = document.createElement('tr');
        for (const val of [p.partition, p.low_offset, p.high_offset, p.message_count, p.leader]) {
          const td = document.createElement('td');
          td.textContent = String(val);
          tr.appendChild(td);
        }
        tbody.appendChild(tr);
      }
    }
    table.appendChild(tbody);
    body.append(dl, table);
  } catch (err) {
    body.innerHTML = '';
    const msg = document.createElement('div');
    msg.className = 'empty-state';
    msg.textContent = `Failed to load topic watermarks: ${err.message}`;
    body.appendChild(msg);
  }
}

export function inspectConsumerGroup(group) {
  const meta = document.getElementById('inspector-meta');
  const body = document.getElementById('inspector-body');
  meta.textContent = `Consumer Group · ${group.name}`;
  body.innerHTML = '';

  const dl = buildKeyValueList([
    ['Group Name', group.name],
    ['State', group.state || '—'],
    ['Protocol', group.protocol_type || '—'],
    ['Members', String(group.members ? group.members.length : 0)],
  ]);

  const table = document.createElement('table');
  table.className = 'data-table mini-table';
  table.innerHTML = `
    <thead>
      <tr>
        <th>Client ID</th>
        <th>Client Host</th>
        <th>Member ID</th>
      </tr>
    </thead>
  `;
  const tbody = document.createElement('tbody');
  if (!group.members || !group.members.length) {
    const tr = document.createElement('tr');
    const td = document.createElement('td');
    td.colSpan = 3;
    td.className = 'empty-state';
    td.textContent = 'No active members in this group.';
    tr.appendChild(td);
    tbody.appendChild(tr);
  } else {
    for (const m of group.members) {
      const tr = document.createElement('tr');
      for (const val of [m.client_id || '—', m.client_host || '—', m.id || '—']) {
        const td = document.createElement('td');
        td.textContent = val;
        tr.appendChild(td);
      }
      tbody.appendChild(tr);
    }
  }
  table.appendChild(tbody);
  body.append(dl, table);
}

function buildDlqCard(ce) {
  const card = document.createElement('div');
  card.className = 'dlq-card';

  const heading = document.createElement('h3');
  heading.textContent = 'Dead-Letter Queue (DLQ) Record';
  card.appendChild(heading);

  const defaultTarget =
    ce.dlq_original_topic ||
    (ce.topic && ce.topic.endsWith('.dlq') ? ce.topic.slice(0, -4) : '');

  const dl = buildKeyValueList([
    ['Original Topic', ce.dlq_original_topic || defaultTarget || '—'],
    ['Error Reason', ce.dlq_error_reason || '—'],
    ['Attempts', ce.dlq_attempts != null ? String(ce.dlq_attempts) : '—'],
  ]);
  card.appendChild(dl);

  const bar = document.createElement('div');
  bar.className = 'dlq-replay-bar';

  const targetLabel = document.createElement('label');
  targetLabel.className = 'sr-only';
  targetLabel.htmlFor = 'dlq-target-topic';
  targetLabel.textContent = 'Replay target topic';

  const targetInput = document.createElement('input');
  targetInput.type = 'text';
  targetInput.id = 'dlq-target-topic';
  targetInput.className = 'search-input';
  targetInput.value = defaultTarget;
  targetInput.placeholder = 'Target topic...';

  const btn = document.createElement('button');
  btn.type = 'button';
  btn.className = 'btn btn-primary';
  btn.textContent = 'Replay to Original Topic';

  const feedback = document.createElement('div');
  feedback.className = 'replay-feedback';
  feedback.setAttribute('role', 'status');
  feedback.setAttribute('aria-live', 'polite');

  btn.addEventListener('click', async () => {
    const targetTopic = targetInput.value.trim();
    if (!targetTopic) {
      feedback.className = 'replay-feedback err';
      feedback.textContent = 'Please enter a target topic before replaying.';
      return;
    }

    btn.disabled = true;
    btn.textContent = 'Replaying...';
    feedback.className = 'replay-feedback';
    feedback.textContent = '';

    try {
      const res = await replayDlqMessage({
        seq: ce.seq,
        ce_id: ce.ce_id,
        target_topic: targetTopic,
      });
      feedback.className = 'replay-feedback ok';
      feedback.textContent = `Replayed to ${res.target_topic} (p${res.partition}@${res.offset})`;
    } catch (err) {
      feedback.className = 'replay-feedback err';
      feedback.textContent = `Replay failed: ${err.message}`;
    } finally {
      btn.disabled = false;
      btn.textContent = 'Replay to Original Topic';
    }
  });

  bar.append(targetLabel, targetInput, btn);
  card.append(bar, feedback);
  return card;
}

function buildKeyValueList(fields) {
  const dl = document.createElement('dl');
  dl.className = 'inspector-kv';
  for (const [label, value] of fields) {
    const dt = document.createElement('dt');
    dt.textContent = label;
    const dd = document.createElement('dd');
    dd.textContent = value;
    dl.append(dt, dd);
  }
  return dl;
}

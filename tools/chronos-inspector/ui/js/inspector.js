import { fetchConsumerGroupLag, replayDlqMessage } from './api.js';

let currentCopyPayload = null;
let drawerInitialized = false;
let groupLagRequestId = 0;

export function initDrawer() {
  if (drawerInitialized) return;
  drawerInitialized = true;

  const dialog = document.getElementById('detail-drawer');
  const copyBtn = document.getElementById('btn-copy-json');

  if (copyBtn) {
    copyBtn.addEventListener('click', async () => {
      if (!currentCopyPayload) return;
      try {
        await navigator.clipboard.writeText(currentCopyPayload);
        const orig = copyBtn.textContent;
        copyBtn.textContent = 'Copied';
        setTimeout(() => {
          copyBtn.textContent = orig;
        }, 1400);
      } catch {
        // clipboard unavailable in insecure context
      }
    });
  }

  // Fallback light-dismiss for browsers without <dialog closedby="any"> (e.g. Safari)
  if (dialog && !('closedBy' in HTMLDialogElement.prototype)) {
    const outside = (e) => {
      const r = dialog.getBoundingClientRect();
      return e.clientX < r.left || e.clientX > r.right || e.clientY < r.top || e.clientY > r.bottom;
    };
    let pressedOutside = false;
    dialog.addEventListener('pointerdown', (e) => {
      pressedOutside = outside(e);
    });
    dialog.addEventListener('pointerup', (e) => {
      if (pressedOutside && outside(e)) dialog.close();
    });
  }
}

function openDrawer(title, subtitle, copyData = null) {
  initDrawer();
  const dialog = document.getElementById('detail-drawer');
  const titleEl = document.getElementById('drawer-title');
  const metaEl = document.getElementById('inspector-meta');
  const copyBtn = document.getElementById('btn-copy-json');

  titleEl.textContent = title;
  metaEl.textContent = subtitle;

  if (copyData != null) {
    currentCopyPayload = typeof copyData === 'string' ? copyData : JSON.stringify(copyData, null, 2);
    copyBtn.hidden = false;
  } else {
    currentCopyPayload = null;
    copyBtn.hidden = true;
  }

  if (!dialog.open) {
    dialog.showModal();
  }
}

export function inspectFlowMessage(msg) {
  openDrawer(`Trace Hop #${msg.seq}`, `${msg.from} -> ${msg.to}`, msg);

  const body = document.getElementById('inspector-body');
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

  body.append(
    buildSection('Metadata', dl),
    buildJsonSection('Payload', msg.payload ?? {}),
  );
}

export function inspectCloudEvent(ce) {
  const isDlq = Boolean(ce.is_dlq || ce.dlq_original_topic || ce.dlq_error_reason);
  openDrawer(
    isDlq ? 'DLQ CloudEvent' : 'Kafka CloudEvent',
    `${ce.topic} · p${ce.partition}@${ce.offset}`,
    ce,
  );

  const body = document.getElementById('inspector-body');
  body.innerHTML = '';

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
    ['Payload Size', `${ce.payload_bytes} B`],
  ]);

  body.append(
    buildSection('CloudEvent Envelope', dl),
    buildTextSection('Data Preview', ce.data_preview || '<empty>'),
    buildJsonSection('Attributes & Headers', ce.attributes ?? {}),
  );
}

export function inspectTopicMessage(msg) {
  const isDlq = Boolean(msg.is_dlq || msg.dlq_original_topic || msg.dlq_error_reason);
  openDrawer(
    isDlq ? 'DLQ Topic Message' : 'Topic Message',
    `${msg.topic} · partition ${msg.partition} @ offset ${msg.offset}`,
    msg,
  );

  const body = document.getElementById('inspector-body');
  body.innerHTML = '';

  if (isDlq) {
    body.appendChild(buildDlqCard(msg));
  }

  const dl = buildKeyValueList([
    ['Topic', msg.topic],
    ['Partition / Offset', `p${msg.partition} @ ${msg.offset}`],
    ['Timestamp', msg.timestamp || '—'],
    ['Partition Key', msg.partition_key || '(unordered / NULL)'],
    ['CE ID', msg.ce_id || '—'],
    ['CE Type', msg.ce_type || '—'],
    ['CE Source', msg.ce_source || '—'],
    ['CE Subject', msg.ce_subject || '—'],
    ['Correlation ID', msg.correlation_id || '—'],
    ['Traceparent', msg.traceparent || '—'],
    ['Payload Size', `${msg.payload_bytes} B`],
  ]);

  body.appendChild(buildSection('Message Metadata', dl));

  if (msg.data_json != null) {
    body.appendChild(buildJsonSection('Decoded JSON Payload', msg.data_json));
  } else {
    body.appendChild(buildTextSection('Payload Preview', msg.data_preview || '<empty>'));
  }

  const headerKeys = msg.headers && typeof msg.headers === 'object' ? Object.keys(msg.headers) : [];
  if (headerKeys.length > 0) {
    body.appendChild(buildJsonSection('Kafka Headers', msg.headers));
  }
  if (msg.attributes && Object.keys(msg.attributes).length > 0) {
    body.appendChild(buildJsonSection('CloudEvent Attributes', msg.attributes));
  }
}

export function inspectConsumerGroup(group) {
  openDrawer('Consumer Group', group.name, group);

  const body = document.getElementById('inspector-body');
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

  const lagContainer = document.createElement('div');
  lagContainer.className = 'lag-container';
  const lagLoading = document.createElement('p');
  lagLoading.className = 'card-subtitle';
  lagLoading.textContent = 'Loading per-partition consumer lag from Kafka...';
  lagContainer.appendChild(lagLoading);

  body.append(
    buildSection('Group Summary', dl),
    buildSection('Consumer Lag', lagContainer),
    buildSection('Active Members', table),
  );

  const reqId = ++groupLagRequestId;
  fetchConsumerGroupLag(group.name)
    .then((lagData) => {
      if (reqId !== groupLagRequestId || !lagContainer.isConnected) return;
      renderConsumerGroupLag(lagContainer, lagData);
    })
    .catch((err) => {
      if (reqId !== groupLagRequestId || !lagContainer.isConnected) return;
      lagContainer.innerHTML = '';
      const errEl = document.createElement('div');
      errEl.className = 'replay-feedback err';
      errEl.textContent = `Failed to load consumer lag: ${err.message}`;
      lagContainer.appendChild(errEl);
    });
}

function renderConsumerGroupLag(container, lagData) {
  container.innerHTML = '';

  const totalLag = Number(lagData.total_lag ?? 0);
  const partitions = lagData.partitions || [];

  const summary = document.createElement('div');
  summary.className = 'lag-summary';

  const totalLabel = document.createElement('span');
  totalLabel.textContent = 'Total Lag';

  const totalPill = document.createElement('span');
  totalPill.className =
    totalLag === 0 ? 'pill pill-green tabular' : totalLag > 100 ? 'pill pill-error tabular' : 'pill pill-compensate tabular';
  totalPill.textContent = String(totalLag);

  const partCount = document.createElement('span');
  partCount.className = 'card-subtitle tabular';
  partCount.textContent = `${partitions.length} committed partition${partitions.length === 1 ? '' : 's'}`;

  summary.append(totalLabel, totalPill, partCount);
  container.appendChild(summary);

  const lagTable = document.createElement('table');
  lagTable.className = 'data-table mini-table';
  lagTable.innerHTML = `
    <thead>
      <tr>
        <th>Topic</th>
        <th>Partition</th>
        <th>Committed</th>
        <th>High</th>
        <th>Lag</th>
      </tr>
    </thead>
  `;

  const lagTbody = document.createElement('tbody');
  if (!partitions.length) {
    const tr = document.createElement('tr');
    const td = document.createElement('td');
    td.colSpan = 5;
    td.className = 'empty-state';
    td.textContent = 'No committed offsets found for this consumer group.';
    tr.appendChild(td);
    lagTbody.appendChild(tr);
  } else {
    for (const p of partitions) {
      const tr = document.createElement('tr');

      const tdTopic = document.createElement('td');
      tdTopic.textContent = p.topic;

      const tdPart = document.createElement('td');
      tdPart.className = 'tabular';
      tdPart.textContent = String(p.partition);

      const tdCommitted = document.createElement('td');
      tdCommitted.className = 'tabular';
      tdCommitted.textContent = String(p.committed_offset);

      const tdHigh = document.createElement('td');
      tdHigh.className = 'tabular';
      tdHigh.textContent = String(p.high_offset);

      const tdLag = document.createElement('td');
      const lagPill = document.createElement('span');
      lagPill.className =
        p.lag === 0 ? 'pill pill-green tabular' : p.lag > 100 ? 'pill pill-error tabular' : 'pill pill-compensate tabular';
      lagPill.textContent = String(p.lag);
      tdLag.appendChild(lagPill);

      tr.append(tdTopic, tdPart, tdCommitted, tdHigh, tdLag);
      lagTbody.appendChild(tr);
    }
  }

  lagTable.appendChild(lagTbody);
  container.appendChild(lagTable);
}

function buildSection(title, contentEl) {
  const wrap = document.createElement('section');
  const h = document.createElement('h2');
  h.className = 'drawer-section-title';
  h.textContent = title;
  wrap.append(h, contentEl);
  return wrap;
}

function buildJsonSection(title, value) {
  const pre = document.createElement('pre');
  pre.className = 'json-block';
  pre.textContent = JSON.stringify(value, null, 2);
  return buildSection(title, pre);
}

function buildTextSection(title, text) {
  const pre = document.createElement('pre');
  pre.className = 'json-block';
  pre.textContent = text;
  return buildSection(title, pre);
}

function buildDlqCard(ce) {
  const card = document.createElement('div');
  card.className = 'dlq-card';

  const heading = document.createElement('h2');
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
        seq: ce.seq ?? null,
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

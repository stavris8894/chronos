export function inspectFlowMessage(msg) {
  const meta = document.getElementById('inspector-meta');
  const body = document.getElementById('inspector-body');
  meta.textContent = `Hop #${msg.seq} · ${msg.from} -> ${msg.to}`;

  body.innerHTML = '';
  const dl = document.createElement('dl');
  dl.className = 'inspector-kv';

  const fields = [
    ['Correlation ID', msg.correlation_id || '—'],
    ['Traceparent', msg.traceparent || '—'],
    ['Service', msg.service || '—'],
    ['Route', `${msg.from} -> ${msg.to}`],
    ['Protocol / Kind', `${msg.protocol} / ${msg.kind}`],
    ['Summary', msg.summary || '—'],
    ['Duration', msg.duration_ms != null ? `${msg.duration_ms} ms` : '—'],
    ['Timestamp', msg.timestamp || '—'],
  ];

  for (const [label, value] of fields) {
    const dt = document.createElement('dt');
    dt.textContent = label;
    const dd = document.createElement('dd');
    dd.textContent = value;
    dl.append(dt, dd);
  }

  const pre = document.createElement('pre');
  pre.className = 'json-block';
  pre.textContent = JSON.stringify(msg.payload ?? {}, null, 2);

  body.append(dl, pre);
}

export function inspectCloudEvent(ce) {
  const meta = document.getElementById('inspector-meta');
  const body = document.getElementById('inspector-body');
  meta.textContent = `CloudEvent · ${ce.topic} p${ce.partition}@${ce.offset}`;

  body.innerHTML = '';
  const dl = document.createElement('dl');
  dl.className = 'inspector-kv';

  const fields = [
    ['Topic', `${ce.topic} (partition ${ce.partition}, offset ${ce.offset})`],
    ['Partition Key', ce.partition_key || '(unordered / NULL)'],
    ['CE ID', ce.ce_id || '—'],
    ['CE Type', ce.ce_type || '—'],
    ['CE Source', ce.ce_source || '—'],
    ['CE Subject', ce.ce_subject || '—'],
    ['Correlation ID', ce.correlation_id || '—'],
    ['Traceparent', ce.traceparent || '—'],
    ['Data Preview', `${ce.data_preview} (${ce.payload_bytes} B)`],
  ];

  for (const [label, value] of fields) {
    const dt = document.createElement('dt');
    dt.textContent = label;
    const dd = document.createElement('dd');
    dd.textContent = value;
    dl.append(dt, dd);
  }

  const pre = document.createElement('pre');
  pre.className = 'json-block';
  pre.textContent = JSON.stringify(ce.attributes ?? {}, null, 2);

  body.append(dl, pre);
}

/** Right-hand Message & CloudEvent Payload Inspector panel. */

function renderKeyValueList(entries) {
  const dl = document.getElementById('inspector-meta');
  const frag = document.createDocumentFragment();
  for (const [key, val] of entries) {
    const dt = document.createElement('dt');
    dt.textContent = key;
    const dd = document.createElement('dd');
    dd.textContent = val;
    frag.append(dt, dd);
  }
  dl.replaceChildren(frag);
}

export function inspectFlowMessage(msg) {
  document.getElementById('inspector-proto').textContent = `${msg.protocol} · ${msg.kind}`;
  const entries = [
    ['Route', `${msg.from} → ${msg.to}`],
    ['Correlation ID', msg.correlation_id || '—'],
    ['W3C traceparent', msg.traceparent || '—'],
    ['Timestamp', msg.timestamp],
  ];
  if (msg.duration_ms != null) {
    entries.push(['Latency', `${msg.duration_ms} ms`]);
  }
  renderKeyValueList(entries);
  document.getElementById('inspector-json').textContent = JSON.stringify(msg.payload, null, 2);
}

export function inspectCloudEvent(ce) {
  document.getElementById('inspector-proto').textContent = 'CloudEvents v1.0 · Kafka';
  renderKeyValueList([
    ['CloudEvent ID', ce.id],
    ['Type', ce.event_type],
    ['Source', ce.source],
    ['Topic', ce.topic],
    ['Ordering Key', ce.partition_key || 'Unordered (NULL Kafka key)'],
    ['Correlation ID', ce.correlation_id],
    ['Inbox Status', `Processed ×${ce.processed_count}, Duplicate skips ×${ce.duplicate_skips}`],
  ]);
  document.getElementById('inspector-json').textContent = JSON.stringify(ce.payload_json, null, 2);
}

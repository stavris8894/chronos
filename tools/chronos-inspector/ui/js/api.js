export async function fetchState() {
  const res = await fetch('/api/state');
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

export async function fetchTopicDetails(topic) {
  const res = await fetch(`/api/kafka/topics/${encodeURIComponent(topic)}`);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || `HTTP ${res.status}`);
  }
  return data;
}

export async function fetchTopicMessages(topic, { partition = null, limit = 50 } = {}) {
  const params = new URLSearchParams();
  if (partition !== null && partition !== undefined && partition !== '') {
    params.set('partition', String(partition));
  }
  if (limit) {
    params.set('limit', String(limit));
  }
  const qs = params.toString();
  const url = `/api/kafka/topics/${encodeURIComponent(topic)}/messages${qs ? `?${qs}` : ''}`;
  const res = await fetch(url);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || `HTTP ${res.status}`);
  }
  return data;
}

export async function fetchConsumerGroups() {
  const res = await fetch('/api/kafka/groups');
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || `HTTP ${res.status}`);
  }
  return data;
}

export async function fetchConsumerGroupLag(group) {
  const res = await fetch(`/api/kafka/groups/${encodeURIComponent(group)}/lag`);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || `HTTP ${res.status}`);
  }
  return data;
}

export async function publishTopicMessage(topic, payload) {
  const res = await fetch(`/api/kafka/topics/${encodeURIComponent(topic)}/publish`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || `HTTP ${res.status}`);
  }
  return data;
}

export async function replayDlqMessage({ seq, ce_id, target_topic }) {
  const res = await fetch('/api/kafka/dlq/replay', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ seq, ce_id, target_topic }),
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || `HTTP ${res.status}`);
  }
  return data;
}

export async function clearAll() {
  await fetch('/api/actions/clear', { method: 'POST' });
}

export function connectSse(onUpdate, onStatus) {
  const es = new EventSource('/api/events');
  es.onopen = () => onStatus('Live', true);
  es.onerror = () => onStatus('Reconnecting...', false);
  es.onmessage = (ev) => {
    try {
      const parsed = JSON.parse(ev.data);
      onUpdate(parsed);
    } catch {
      // ignore keep-alive or malformed frame
    }
  };
  return es;
}

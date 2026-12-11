export async function fetchState() {
  const res = await fetch('/api/state');
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

export async function clearAll() {
  await fetch('/api/actions/clear', { method: 'POST' });
}

export function connectSse(onUpdate, onStatus) {
  const es = new EventSource('/api/events');
  es.onopen = () => onStatus('Live (SSE)', true);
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

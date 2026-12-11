/** Backend HTTP action & SSE event-stream client. */

import { announce } from './state.js';

export async function fetchClusterState() {
  const res = await fetch('/api/state', { signal: AbortSignal.timeout(10_000) });
  if (!res.ok) return null;
  return res.json();
}

export async function postAction(path, body) {
  const res = await fetch(path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(10_000),
  });
  if (!res.ok) {
    const errText = await res.text();
    announce(`Action failed: ${errText}`);
    return null;
  }
  return res.json();
}

export function connectEventStream({ onFlow, onOpen, onError }) {
  const sse = new EventSource('/api/events');
  sse.addEventListener('open', () => onOpen?.());
  sse.addEventListener('error', () => onError?.());
  sse.addEventListener('flow', (ev) => {
    const msg = JSON.parse(ev.data);
    onFlow?.(msg);
  });
  return sse;
}

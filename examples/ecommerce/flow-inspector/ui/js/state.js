/** Shared UI state, topology coordinates, and formatting helpers. */

export const LANES = [
  'client',
  'order-svc',
  'inventory-svc',
  'payment-svc',
  'write-db',
  'read-db',
  'kafka',
  'notification-svc',
];

export const NODE_COORDS = {
  client: { x: 72, y: 125 },
  'order-svc': { x: 300, y: 125 },
  'inventory-svc': { x: 505, y: 48 },
  'write-db': { x: 505, y: 126 },
  'payment-svc': { x: 505, y: 204 },
  'read-db': { x: 765, y: 60 },
  kafka: { x: 765, y: 192 },
  'notification-svc': { x: 1017, y: 192 },
};

export const state = {
  messages: [],
  selectedTrace: 'ALL',
  selectedSeq: null,
  seenSeqs: new Set(),
  activeTraceForTopology: null,
  animQueue: [],
  animating: false,
  animToken: 0,
};

export function resetState() {
  state.messages = [];
  state.seenSeqs.clear();
  state.selectedTrace = 'ALL';
  state.selectedSeq = null;
  state.activeTraceForTopology = null;
  state.animToken += 1;
  state.animQueue = [];
  state.animating = false;
}

export function formatDollars(cents) {
  const whole = Math.floor(cents / 100);
  const frac = String(cents % 100).padStart(2, '0');
  return `$${whole}.${frac}`;
}

export function colorForKind(kind) {
  switch (kind) {
    case 'request':
      return 'var(--accent)';
    case 'response':
      return 'var(--ok)';
    case 'compensate':
      return 'var(--comp)';
    case 'error':
      return 'var(--err)';
    default:
      return 'var(--warn)';
  }
}

export function announce(text) {
  const announcer = document.getElementById('live-announcer');
  if (!announcer) return;
  announcer.textContent = '';
  requestAnimationFrame(() => {
    announcer.textContent = text;
  });
}

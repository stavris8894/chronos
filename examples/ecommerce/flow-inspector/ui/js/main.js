/** Application entrypoint wiring controls, SSE stream, and modular views. */

import { connectEventStream, fetchClusterState, postAction } from './api.js';
import { inspectFlowMessage } from './inspector.js';
import { renderSequence, renderTracePills } from './sequence.js';
import { announce, resetState, state } from './state.js';
import { renderClusterSnapshot } from './tables.js';
import {
  clearTopologyHighlights,
  paintPersistentTopology,
  pumpAnimationQueue,
  updateHopBanner,
} from './topology.js';

function selectMessage(msg, triggerAnimation = false) {
  state.selectedSeq = msg.seq;
  renderSequence({ onSelectMessage: selectMessage });
  if (triggerAnimation) {
    paintPersistentTopology(msg);
  }
  inspectFlowMessage(msg);
}

function selectTrace(traceId) {
  state.selectedTrace = traceId;
  renderTracePills({ onSelectTrace: selectTrace, onSelectMessage: selectMessage });
  renderSequence({ onSelectMessage: selectMessage });
}

function ingestFlowMessage(msg) {
  if (state.seenSeqs.has(msg.seq)) return;
  state.seenSeqs.add(msg.seq);
  state.messages.push(msg);

  renderTracePills({ onSelectTrace: selectTrace, onSelectMessage: selectMessage });
  renderSequence({ onSelectMessage: selectMessage });

  if (state.activeTraceForTopology !== msg.correlation_id) {
    state.activeTraceForTopology = msg.correlation_id;
    state.animToken += 1;
    state.animQueue = [];
    state.animating = false;
  }
  state.animQueue.push(msg);
  pumpAnimationQueue((nextMsg) => selectMessage(nextMsg, true));
}

async function refreshState() {
  const snapshot = await fetchClusterState();
  if (!snapshot) return;
  renderClusterSnapshot(snapshot, {
    onQueryOrder: async (orderId) => {
      const res = await runAction('/api/actions/query-order', { order_id: orderId });
      if (res?.correlation_id) selectTrace(res.correlation_id);
    },
    onRetryOrder: async (order) => {
      const res = await runAction('/api/actions/place-order', {
        order_id: order.order_id,
        idempotency_key: `place-order-${order.order_id}`,
        customer_id: order.customer_id,
        sku: order.sku,
        quantity: order.quantity,
        total_cents: order.total_cents,
        label: `retry-${Date.now().toString(36).slice(-3)}`,
      });
      if (res?.correlation_id) selectTrace(res.correlation_id);
    },
    onRedeliver: async (messageId) => {
      await runAction('/api/actions/redeliver', { message_id: messageId });
      setTimeout(refreshState, 400);
    },
  });
}

async function runAction(path, body) {
  const data = await postAction(path, body);
  if (data) await refreshState();
  return data;
}

function bindControls() {
  document.getElementById('btn-happy').addEventListener('click', async () => {
    announce('Sending happy path order for $45');
    const res = await runAction('/api/actions/place-order', {
      customer_id: 'cust-alice',
      sku: 'RUST-BOOK',
      quantity: 1,
      total_cents: 4500,
      label: 'happy',
    });
    if (res?.correlation_id) {
      selectTrace(res.correlation_id);
      announce(`Order ${res.order_id} ${res.status}`);
    }
  });

  document.getElementById('btn-rollback').addEventListener('click', async () => {
    announce('Sending $999 order to trigger Saga rollback');
    const res = await runAction('/api/actions/place-order', {
      customer_id: 'cust-bob',
      sku: 'RUST-BOOK',
      quantity: 2,
      total_cents: 99900,
      label: 'rollback',
    });
    if (res?.correlation_id) {
      selectTrace(res.correlation_id);
      announce(`Order ${res.order_id} ${res.status} with inventory compensated`);
    }
  });

  document.getElementById('btn-seed').addEventListener('click', async () => {
    const res = await runAction('/api/actions/seed', { sku: 'RUST-BOOK', quantity: 5 });
    if (res) announce(`Seeded 5 units. Available stock is now ${res.available}`);
  });

  document.getElementById('btn-rebuild').addEventListener('click', async () => {
    announce('Rebuilding Read DB #2 from compacted Write DB #1 event stream');
    const res = await runAction('/api/actions/rebuild-read-model', {});
    if (res?.correlation_id) {
      selectTrace(res.correlation_id);
      announce(`Rebuilt Read DB #2 from ${res.replayed} compacted events in ${res.duration_ms}ms`);
    }
  });

  document.getElementById('btn-clear').addEventListener('click', async () => {
    await runAction('/api/actions/clear', {});
    resetState();
    clearTopologyHighlights();
    updateHopBanner(null);
    renderTracePills({ onSelectTrace: selectTrace, onSelectMessage: selectMessage });
    renderSequence({ onSelectMessage: selectMessage });
    announce('Cleared message flow timeline');
  });

  document.getElementById('btn-replay').addEventListener('click', () => {
    const list =
      state.selectedTrace === 'ALL'
        ? state.messages
        : state.messages.filter((m) => (m.correlation_id || 'uncorrelated') === state.selectedTrace);
    if (list.length === 0) return;
    state.animToken += 1;
    state.animQueue = [...list];
    state.animating = false;
    pumpAnimationQueue((nextMsg) => selectMessage(nextMsg, true));
  });

  const dialog = document.getElementById('custom-order-dialog');
  document.getElementById('btn-custom').addEventListener('click', () => dialog.showModal());
  document.getElementById('btn-cancel-dialog').addEventListener('click', () => dialog.close());
  document.getElementById('custom-order-form').addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const fd = new FormData(ev.currentTarget);
    const totalCents = Math.round(Number(fd.get('dollars')) * 100);
    const qty = Number(fd.get('quantity'));
    const customerId = String(fd.get('customer_id'));
    dialog.close();
    const res = await runAction('/api/actions/place-order', {
      customer_id: customerId,
      sku: 'RUST-BOOK',
      quantity: qty,
      total_cents: totalCents,
      label: 'custom',
    });
    if (res?.correlation_id) selectTrace(res.correlation_id);
  });
}

function init() {
  bindControls();

  const sseBadge = document.getElementById('sse-badge');
  connectEventStream({
    onOpen: () => {
      sseBadge.textContent = 'SSE Live';
    },
    onError: () => {
      sseBadge.textContent = 'Reconnecting…';
    },
    onFlow: (msg) => {
      ingestFlowMessage(msg);
      refreshState();
    },
  });

  refreshState();
}

init();

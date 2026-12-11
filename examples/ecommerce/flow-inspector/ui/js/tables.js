/** Live CQRS Read Model table and Kafka CloudEvents / Consumer Inbox table. */

import { announce, formatDollars } from './state.js';
import { inspectCloudEvent } from './inspector.js';

export function renderClusterSnapshot(snapshot, { onQueryOrder, onRetryOrder, onRedeliver }) {
  document.getElementById('mode-badge').textContent = snapshot.mode;
  document.getElementById('limit-badge').textContent = `Pay Limit: ${formatDollars(snapshot.payment_limit_cents)}`;
  document.getElementById('stock-avail').textContent = String(snapshot.stock.available);
  document.getElementById('stock-res').textContent = String(snapshot.stock.reserved);

  renderOrdersTable(snapshot.orders, { onQueryOrder, onRetryOrder });
  renderCloudEventsTable(snapshot.cloudevents, { onRedeliver });
}

function renderOrdersTable(orders, { onQueryOrder, onRetryOrder }) {
  const tbody = document.getElementById('orders-tbody');
  if (orders.length === 0) {
    const tr = document.createElement('tr');
    const td = document.createElement('td');
    td.colSpan = 7;
    td.className = 'empty-state';
    td.textContent = 'No orders projected yet.';
    tr.appendChild(td);
    tbody.replaceChildren(tr);
    return;
  }

  const rows = orders.toReversed().map((o) => {
    const tr = document.createElement('tr');
    const cells = [o.order_id, o.customer_id, `${o.sku} ×${o.quantity}`, formatDollars(o.total_cents)];
    for (const text of cells) {
      const td = document.createElement('td');
      td.textContent = text;
      tr.appendChild(td);
    }

    const statusTd = document.createElement('td');
    const pill = document.createElement('span');
    pill.className = `status-pill status-${o.status}`;
    pill.textContent = o.status;
    statusTd.appendChild(pill);
    tr.appendChild(statusTd);

    const detailTd = document.createElement('td');
    detailTd.textContent =
      o.status === 'CONFIRMED' ? `${o.reservation_id} / ${o.payment_id}` : o.cancel_reason || '—';
    tr.appendChild(detailTd);

    const actionTd = document.createElement('td');
    const wrap = document.createElement('div');
    wrap.className = 'action-cell';

    const queryBtn = document.createElement('button');
    queryBtn.type = 'button';
    queryBtn.className = 'btn-sm btn-accent';
    queryBtn.textContent = 'Query';
    queryBtn.addEventListener('click', () => {
      announce(`Querying ${o.order_id} via gRPC GetOrder against Read DB #2`);
      onQueryOrder(o.order_id);
    });

    const retryBtn = document.createElement('button');
    retryBtn.type = 'button';
    retryBtn.className = 'btn-sm btn-rollback';
    retryBtn.textContent = 'Retry RPC';
    retryBtn.title = `Re-send PlaceOrder with x-idempotency-key: place-order-${o.order_id}`;
    retryBtn.addEventListener('click', () => {
      announce(`Retrying PlaceOrder for ${o.order_id} with same x-idempotency-key`);
      onRetryOrder(o);
    });

    wrap.append(queryBtn, retryBtn);
    actionTd.appendChild(wrap);
    tr.appendChild(actionTd);
    return tr;
  });

  tbody.replaceChildren(...rows);
}

function renderCloudEventsTable(cloudevents, { onRedeliver }) {
  document.getElementById('ce-count').textContent = `${cloudevents.length} messages`;
  const tbody = document.getElementById('ce-tbody');
  if (cloudevents.length === 0) {
    const tr = document.createElement('tr');
    const td = document.createElement('td');
    td.colSpan = 5;
    td.className = 'empty-state';
    td.textContent = 'No CloudEvents published yet.';
    tr.appendChild(td);
    tbody.replaceChildren(tr);
    return;
  }

  const rows = cloudevents.toReversed().map((ce) => {
    const tr = document.createElement('tr');
    const shortType = ce.event_type.split('.').at(-1) ?? ce.event_type;

    const typeTd = document.createElement('td');
    const typePill = document.createElement('span');
    typePill.className = `status-pill status-${ce.status || 'PENDING'}`;
    typePill.textContent = shortType;
    typeTd.appendChild(typePill);
    tr.appendChild(typeTd);

    const topicTd = document.createElement('td');
    topicTd.textContent = `${ce.topic} (${ce.subject})`;
    tr.appendChild(topicTd);

    const keyTd = document.createElement('td');
    keyTd.textContent = ce.partition_key ? `key=${ce.partition_key}` : 'Unordered (NULL)';
    tr.appendChild(keyTd);

    const inboxTd = document.createElement('td');
    inboxTd.textContent =
      ce.processed_count > 0
        ? `Delivered ×${ce.processed_count}` +
          (ce.duplicate_skips > 0 ? ` · Deduped ×${ce.duplicate_skips}` : '')
        : 'In transit…';
    tr.appendChild(inboxTd);

    const actTd = document.createElement('td');
    const wrap = document.createElement('div');
    wrap.className = 'action-cell';

    const inspectBtn = document.createElement('button');
    inspectBtn.type = 'button';
    inspectBtn.className = 'btn-sm';
    inspectBtn.textContent = 'Inspect';
    inspectBtn.addEventListener('click', () => inspectCloudEvent(ce));

    const redeliverBtn = document.createElement('button');
    redeliverBtn.type = 'button';
    redeliverBtn.className = 'btn-sm btn-rollback';
    redeliverBtn.textContent = 'Redeliver';
    redeliverBtn.addEventListener('click', () => {
      announce(`Simulating duplicate Kafka redelivery of ${ce.id}`);
      onRedeliver(ce.id);
    });

    wrap.append(inspectBtn, redeliverBtn);
    actTd.appendChild(wrap);
    tr.appendChild(actTd);
    return tr;
  });

  tbody.replaceChildren(...rows);
}

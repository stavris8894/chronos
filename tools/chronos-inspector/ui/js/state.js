export const appState = {
  kafkaBrokers: '',
  nodes: [],
  edges: [],
  topics: [],
  cloudevents: [],
  messages: [],
  consumerGroups: [],
  groupsLoaded: false,
  groupsError: null,

  // Workspace navigation
  activeView: 'topology',
  activeStreamTab: 'cloudevents',

  // Topology & Stream filters
  selectedTrace: 'all',
  selectedTopic: 'all',
  selectedNode: null,
  showTestTopics: false,
  searchQuery: '',
  dlqOnly: false,
  errorsOnly: false,
  activeCorrelationId: null,

  // Topics & Messages browser state
  inspectedTopic: null,
  inspectedPartition: null,
  topicMsgLimit: 50,
  topicMsgSearch: '',
  topicsSearch: '',
  topicsDlqOnly: false,
  topicBrowseData: null,
  topicBrowseLoading: false,
  topicBrowseError: null,
};

export function toggleSelectedNode(nodeId) {
  appState.selectedNode = appState.selectedNode === nodeId ? null : nodeId;
}

export function clearSelectedNode() {
  appState.selectedNode = null;
}

export function applySnapshot(snap) {
  appState.kafkaBrokers = snap.kafka_brokers || '';
  appState.nodes = snap.nodes || [];
  appState.edges = snap.edges || [];
  appState.topics = snap.topics || [];
  appState.cloudevents = snap.cloudevents || [];
  appState.messages = snap.messages || [];

  if (appState.selectedNode && !appState.nodes.some((n) => n.id === appState.selectedNode)) {
    appState.selectedNode = null;
  }

  if (appState.messages.length > 0) {
    appState.activeCorrelationId = appState.messages[appState.messages.length - 1].correlation_id;
  } else {
    appState.activeCorrelationId = null;
  }
}

export function upsertFlowMessage(msg) {
  appState.messages.push(msg);
  if (appState.messages.length > 1000) appState.messages.shift();
  appState.activeCorrelationId = msg.correlation_id;

  touchNode(msg.from, msg.timestamp);
  touchNode(msg.to, msg.timestamp);

  let edge = appState.edges.find((e) => e.from === msg.from && e.to === msg.to);
  if (!edge) {
    edge = {
      from: msg.from,
      to: msg.to,
      protocols: [],
      count: 0,
      last_summary: '',
      last_kind: '',
    };
    appState.edges.push(edge);
  }
  edge.count += 1;
  edge.last_summary = msg.summary;
  edge.last_kind = msg.kind;
  if (!edge.protocols.includes(msg.protocol)) {
    edge.protocols.push(msg.protocol);
  }
}

export function upsertCloudEvent(ce) {
  appState.cloudevents.push(ce);
  if (appState.cloudevents.length > 500) appState.cloudevents.shift();
  const topic = appState.topics.find((t) => t.name === ce.topic);
  if (topic) topic.message_count += 1;
}

function touchNode(id, timestamp) {
  let node = appState.nodes.find((n) => n.id === id);
  if (!node) {
    node = { id, role: inferRole(id), message_count: 0, last_seen: timestamp };
    appState.nodes.push(node);
  }
  node.message_count += 1;
  node.last_seen = timestamp;
}

function inferRole(id) {
  const lower = id.toLowerCase();
  if (lower === 'client' || lower.includes('gateway') || lower.includes('browser')) return 'client';
  if (lower === 'kafka' || lower.startsWith('kafka:') || lower.startsWith('topic:') || lower.includes('broker')) return 'broker';
  if (lower.includes('db') || lower.includes('postgres') || lower.includes('store') || lower.includes('redis')) return 'database';
  return 'service';
}

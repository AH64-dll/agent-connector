'use strict';

/* Local dashboard controller.
 * Every node is created with document.createElement and filled with textContent.
 * No markup strings are ever interpreted by the browser. */

let csrfToken = null;
let csrfFailed = false;
let refreshTimer = null;

const TOOLS = ['read_repo_file', 'git_diff', 'get_repo_status', 'run_tests'];
const POLICIES = ['deny', 'ask', 'auto'];
const ROLES = ['Generalist', 'Backend', 'Frontend', 'Security', 'UX-UI', 'Custom'];
const THEMES = [
  { id: 'warm-dark', label: 'Warm Dark' },
  { id: 'sepia-dim', label: 'Dim Sepia' },
  { id: 'soft-paper', label: 'Soft Paper' }
];
let themeIndex = 0;
const renderedKeys = new Map();

function bindThemeToggle() {
  const btn = byId('theme-toggle');
  if (!btn) {
    return;
  }
  function applyTheme() {
    const current = THEMES[themeIndex];
    document.documentElement.setAttribute('data-theme', current.id);
    btn.textContent = 'Theme: ' + current.label;
  }
  btn.addEventListener('click', function () {
    themeIndex = (themeIndex + 1) % THEMES.length;
    applyTheme();
  });
  applyTheme();
}

function byId(id) {
  return document.getElementById(id);
}

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) {
    node.className = className;
  }
  if (text !== undefined && text !== null) {
    node.textContent = String(text);
  }
  return node;
}

function clearNode(node) {
  while (node.firstChild) {
    node.removeChild(node.firstChild);
  }
}

function setMessage(id, message, kind) {
  const node = byId(id);
  if (!node) {
    return;
  }
  node.textContent = message || '';
  node.classList.remove('is-error', 'is-success', 'is-info');
  if (kind && message) {
    node.classList.add('is-' + kind);
  }
}

function setCardMessage(node, message, kind) {
  node.textContent = message || '';
  node.className = 'card-status' + (kind ? ' is-' + kind : '');
}

function failCard(node, error) {
  setCardMessage(node, 'Error: ' + error.message, 'error');
}

async function api(path, method, body) {
  const options = { method: method, headers: { Accept: 'application/json' } };
  if (method !== 'GET') {
    options.headers['Content-Type'] = 'application/json';
    options.headers['X-CSRF-Token'] = csrfToken || '';
    options.body = JSON.stringify(body === undefined ? {} : body);
  }
  const response = await fetch(path, options);
  const raw = await response.text();
  let data = null;
  if (raw) {
    try {
      data = JSON.parse(raw);
    } catch (parseError) {
      data = null;
    }
  }
  if (!response.ok) {
    const message = (data && (data.error || data.message)) || 'Request failed (' + response.status + ')';
    const error = new Error(message);
    error.status = response.status;
    throw error;
  }
  return data;
}

function post(path, body) {
  return api(path, 'POST', body === undefined ? {} : body);
}

function scheduleRefresh() {
  if (refreshTimer !== null) {
    clearTimeout(refreshTimer);
  }
  refreshTimer = setTimeout(function () {
    refreshTimer = null;
    refreshState();
  }, 250);
}

/* Render a list only when its underlying data actually changed. This keeps
 * in-progress form edits from being replaced by the 2-second poll. */
function renderWhenChanged(containerId, key, build) {
  if (renderedKeys.get(containerId) === key) {
    return;
  }
  renderedKeys.set(containerId, key);
  const container = byId(containerId);
  if (!container) {
    return;
  }
  clearNode(container);
  build(container);
}

async function loadCsrf() {
  try {
    const data = await api('/api/csrf', 'GET');
    csrfToken = data && typeof data.csrf_token === 'string' ? data.csrf_token : null;
    if (!csrfToken) {
      csrfFailed = true;
      setMessage('global-status', 'Warning: the daemon returned an empty CSRF token; actions will be rejected.', 'error');
    }
  } catch (error) {
    csrfFailed = true;
    setMessage('global-status', 'Could not load CSRF token: ' + error.message, 'error');
  }
}

async function refreshState() {
  try {
    const state = await api('/api/state', 'GET');
    if (!state || typeof state !== 'object') {
      return;
    }
    if (!csrfFailed) {
      setMessage('global-status', '');
    }
    renderHeader(state);
    renderAgents(Array.isArray(state.agents) ? state.agents : []);
    renderApprovals(Array.isArray(state.pending_approvals) ? state.pending_approvals : []);
    renderEvents(Array.isArray(state.recent_events) ? state.recent_events : []);
  } catch (error) {
    if (!csrfFailed) {
      setMessage('global-status', 'State poll failed: ' + error.message, 'error');
    }
  }
}

function renderHeader(state) {
  const badge = byId('connection-badge');
  const label = byId('connection-label');
  const online = state.connected === true;
  badge.classList.toggle('badge-online', online);
  badge.classList.toggle('badge-offline', !online);
  label.textContent = online ? 'Connected' : 'Disconnected';
  byId('hub-url').textContent = state.hub_url || '—';
  byId('protocol-version').textContent =
    state.protocol_version === null || state.protocol_version === undefined
      ? '—'
      : 'v' + state.protocol_version;
}

/* ---------------- Agents ---------------- */

function renderAgents(agents) {
  const key = JSON.stringify(agents.map(function (agent) {
    const tools = Array.isArray(agent.shared_tools) ? agent.shared_tools : [];
    return [agent.agent_id, agent.display_name, agent.role, agent.paused, agent.driver || 'mcp',
      tools.map(function (tool) { return [tool.name, tool.policy]; })];
  }));
  renderWhenChanged('agent-list', key, function (list) {
    if (agents.length === 0) {
      list.appendChild(el('p', 'empty', 'No local agents yet. Add one above to get started.'));
      return;
    }
    agents.forEach(function (agent) {
      list.appendChild(buildAgentCard(agent));
    });
  });
}

function buildAgentCard(agent) {
  const card = el('article', 'agent-card' + (agent.paused ? ' is-paused' : ''));

  const top = el('div', 'agent-top');
  const identity = el('div');
  identity.appendChild(el('h3', 'agent-name', agent.display_name || 'Unnamed agent'));
  identity.appendChild(el('span', 'agent-id', agent.agent_id || ''));
  top.appendChild(identity);

  const chips = el('div', 'chips');
  chips.appendChild(el('span', 'chip ' + (agent.paused ? 'chip-paused' : 'chip-active'),
    agent.paused ? 'Paused' : 'Active'));
  if (agent.role) {
    chips.appendChild(el('span', 'chip chip-role', agent.role));
  }
  chips.appendChild(el('span', 'chip', agent.driver ? 'CLI: ' + agent.driver : 'MCP'));
  top.appendChild(chips);
  card.appendChild(top);

  const status = el('p', 'card-status');
  const agentId = String(agent.agent_id || '');
  const endpoint = '/api/agents/' + encodeURIComponent(agentId);

  const actions = el('div', 'agent-actions');
  actions.appendChild(el('span', 'role-label', 'Role'));

  const roleSelect = el('select', 'input select small');
  ROLES.forEach(function (role) {
    const option = el('option', null, role);
    option.value = role;
    roleSelect.appendChild(option);
  });
  const currentRole = agent.role || 'Generalist';
  const knownRole = ROLES.indexOf(currentRole) !== -1;
  roleSelect.value = knownRole ? currentRole : 'Custom';
  actions.appendChild(roleSelect);

  const customWrap = el('span', 'custom-role-wrap');
  const customInput = el('input', 'input small');
  customInput.type = 'text';
  customInput.placeholder = 'Custom role';
  customInput.value = knownRole ? '' : currentRole;
  customWrap.hidden = roleSelect.value !== 'Custom';
  customWrap.appendChild(customInput);
  actions.appendChild(customWrap);

  async function applyRole(role) {
    if (!role) {
      setCardMessage(status, 'Enter a custom role first.', 'error');
      return;
    }
    try {
      const result = await post(endpoint + '/role', { role: role });
      setCardMessage(status, result && result.already_resolved ? 'Role already set.' : 'Role updated.', 'success');
      scheduleRefresh();
    } catch (error) {
      failCard(status, error);
    }
  }

  roleSelect.addEventListener('change', function () {
    customWrap.hidden = roleSelect.value !== 'Custom';
    if (roleSelect.value !== 'Custom') {
      applyRole(roleSelect.value);
    }
  });

  const setRoleButton = el('button', 'btn btn-ghost btn-tiny', 'Set');
  setRoleButton.type = 'button';
  setRoleButton.addEventListener('click', function () {
    applyRole(roleSelect.value === 'Custom' ? customInput.value.trim() : roleSelect.value);
  });
  actions.appendChild(setRoleButton);

  const pauseButton = el('button',
    'btn btn-small ' + (agent.paused ? 'btn-ghost' : 'btn-warn'),
    agent.paused ? 'Resume' : 'Pause');
  pauseButton.type = 'button';
  pauseButton.addEventListener('click', async function () {
    pauseButton.disabled = true;
    const verb = agent.paused ? '/resume' : '/stop';
    try {
      await post(endpoint + verb, {});
      setCardMessage(status, agent.paused ? 'Agent resumed.' : 'Agent paused.', 'success');
      scheduleRefresh();
    } catch (error) {
      failCard(status, error);
      pauseButton.disabled = false;
    }
  });
  actions.appendChild(pauseButton);
  card.appendChild(actions);

  const toolsBox = el('div', 'tools-box');
  toolsBox.appendChild(el('span', 'tools-label', 'Tool permissions'));
  const policyByTool = {};
  (Array.isArray(agent.shared_tools) ? agent.shared_tools : []).forEach(function (tool) {
    policyByTool[tool.name] = tool.policy;
  });

  TOOLS.forEach(function (toolName) {
    const row = el('div', 'tool-row');
    row.appendChild(el('span', 'tool-name', toolName));
    const group = el('div', 'segmented');
    POLICIES.forEach(function (policy) {
      const button = el('button',
        'seg-btn policy-' + policy + (policyByTool[toolName] === policy ? ' active' : ''),
        policy.toUpperCase());
      button.type = 'button';
      button.addEventListener('click', async function () {
        button.disabled = true;
        try {
          await post('/api/tools/policy', {
            agent_id: agentId,
            tool_name: toolName,
            policy: policy
          });
          setCardMessage(status, toolName + ' set to ' + policy + '.', 'success');
          scheduleRefresh();
        } catch (error) {
          failCard(status, error);
          button.disabled = false;
        }
      });
      group.appendChild(button);
    });
    row.appendChild(group);
    toolsBox.appendChild(row);
  });
  card.appendChild(toolsBox);
  card.appendChild(status);
  return card;
}

/* ---------------- Approvals ---------------- */

function renderApprovals(approvals) {
  const key = JSON.stringify(approvals.map(function (approval) {
    return [approval.approval_id, approval.requester_label, approval.tool_name,
      approval.args, approval.expires_in_ms, approval.target_agent_id];
  }));
  renderWhenChanged('approval-list', key, function (list) {
    byId('approval-count').textContent = String(approvals.length);
    byId('approval-empty').hidden = approvals.length > 0;
    approvals.forEach(function (approval) {
      list.appendChild(buildApprovalCard(approval));
    });
  });
}

function buildApprovalCard(approval) {
  const card = el('article', 'approval-card');

  const head = el('div', 'approval-head');
  head.appendChild(el('strong', null, 'Tool approval requested'));
  head.appendChild(el('span', 'chip chip-role', approval.tool_name || 'unknown tool'));
  card.appendChild(head);

  const meta = el('div', 'approval-meta');
  function metaItem(label, value) {
    const wrap = el('div');
    wrap.appendChild(el('span', null, label));
    wrap.appendChild(el('span', null, value));
    return wrap;
  }
  meta.appendChild(metaItem('Requester', approval.requester_label || '—'));
  meta.appendChild(metaItem('Target agent', approval.target_agent_id || '—'));
  const seconds = Math.max(0, Math.round((approval.expires_in_ms || 0) / 1000));
  meta.appendChild(metaItem('Expires in', seconds + 's'));
  card.appendChild(meta);

  let prettyArgs = '';
  try {
    prettyArgs = JSON.stringify(approval.args === undefined ? null : approval.args, null, 2);
  } catch (stringifyError) {
    prettyArgs = String(approval.args);
  }
  card.appendChild(el('pre', 'args-block', prettyArgs));
  card.appendChild(el('p', 'warning', 'Full output will be sent to ' + (approval.requester_label || 'the requester')));

  const status = el('p', 'card-status');
  const actions = el('div', 'approval-actions');
  const endpoint = '/api/approvals/' + encodeURIComponent(String(approval.approval_id || ''));
  const decisions = [
    ['allow_once', 'Allow Once', 'btn-primary'],
    ['allow_in_conversation', 'Allow in Conversation', 'btn-ghost'],
    ['deny', 'Deny', 'btn-danger']
  ];

  decisions.forEach(function (decision) {
    const button = el('button', 'btn btn-small ' + decision[2], decision[1]);
    button.type = 'button';
    button.addEventListener('click', async function () {
      button.disabled = true;
      setCardMessage(status, 'Sending decision…', 'info');
      try {
        const result = await post(endpoint, { decision: decision[0] });
        setCardMessage(status,
          result && result.already_resolved ? 'Already resolved by another action.' : 'Decision sent.',
          'success');
        scheduleRefresh();
      } catch (error) {
        failCard(status, error);
        button.disabled = false;
      }
    });
    actions.appendChild(button);
  });
  card.appendChild(actions);
  card.appendChild(status);
  return card;
}

/* ---------------- Events ---------------- */

function renderEvents(events) {
  const key = JSON.stringify(events.map(function (entry) {
    return [entry.timestamp, entry.level, entry.message];
  }));
  renderWhenChanged('event-list', key, function (list) {
    const recent = events.slice().reverse().slice(0, 60);
    if (recent.length === 0) {
      list.appendChild(el('p', 'empty', 'No events recorded yet.'));
      return;
    }
    recent.forEach(function (entry) {
      const row = el('div', 'event-row');
      row.appendChild(el('time', 'event-time', formatTimestamp(entry.timestamp)));
      const levelText = String(entry.level || 'info').toLowerCase();
      const levelClass = levelText.replace(/[^a-z0-9]+/g, '-');
      row.appendChild(el('span', 'level level-' + levelClass, levelText));
      row.appendChild(el('span', 'event-msg', entry.message || ''));
      list.appendChild(row);
    });
  });
}

function formatTimestamp(value) {
  if (!value) {
    return '—';
  }
  const date = new Date(value);
  if (!isNaN(date.getTime())) {
    return date.toLocaleTimeString();
  }
  return String(value);
}

/* ---------------- Forms ---------------- */

function bindForms() {
  const pairForm = byId('pair-form');
  pairForm.addEventListener('submit', async function (event) {
    event.preventDefault();
    const bundle = byId('bundle-input').value.trim();
    if (!bundle) {
      setMessage('pair-status', 'Enter a pairing bundle starting with ac1_.', 'error');
      return;
    }
    const button = pairForm.querySelector('button[type="submit"]');
    button.disabled = true;
    setMessage('pair-status', 'Connecting to Hub…', 'info');
    try {
      const result = await post('/api/pair', { bundle: bundle });
      setMessage('pair-status', 'Connected to ' + (result && result.hub_url ? result.hub_url : 'Hub') + '.', 'success');
      scheduleRefresh();
    } catch (error) {
      setMessage('pair-status', error.message, 'error');
    } finally {
      button.disabled = false;
    }
  });

  const agentForm = byId('agent-form');
  const roleSelect = byId('preset-role');
  const customField = byId('custom-role-field');
  roleSelect.addEventListener('change', function () {
    customField.hidden = roleSelect.value !== 'Custom';
  });

  agentForm.addEventListener('submit', async function (event) {
    event.preventDefault();
    const displayName = byId('display-name').value.trim();
    if (!displayName) {
      setMessage('agent-form-status', 'Enter a display name.', 'error');
      return;
    }
    let role = roleSelect.value;
    if (role === 'Custom') {
      role = byId('custom-role').value.trim();
      if (!role) {
        setMessage('agent-form-status', 'Enter a custom role or choose a preset.', 'error');
        return;
      }
    }
    const driverSelect = byId('agent-driver');
    const selectedDriver = driverSelect ? driverSelect.value : 'mcp';
    const button = agentForm.querySelector('button[type="submit"]');
    button.disabled = true;
    setMessage('agent-form-status', 'Creating agent…', 'info');
    try {
      const payload = {
        display_name: displayName,
        preset_role: role,
        driver: selectedDriver === 'mcp' ? null : selectedDriver,
        driver_model: selectedDriver === 'opencode' ? 'opencode/hy4-flash-free' : null,
        share_repo_fingerprint: true
      };
      const result = await post('/api/agents', payload);
      const name = result && result.agent ? result.agent.display_name : displayName;
      setMessage('agent-form-status', 'Agent “' + name + '” created.', 'success');
      agentForm.reset();
      customField.hidden = true;
      scheduleRefresh();
    } catch (error) {
      setMessage('agent-form-status', error.message, 'error');
    } finally {
      button.disabled = false;
    }
  });
}

async function init() {
  bindThemeToggle();
  bindForms();
  await loadCsrf();
  await refreshState();
  setInterval(refreshState, 2000);
}

init();

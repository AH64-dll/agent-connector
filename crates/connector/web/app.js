'use strict';

/* Local dashboard. Nodes are only ever built with createElement and textContent, so names,
 * arguments and messages that come from other people can never become markup. */

let csrfToken = '';
let setup = { drivers: [], ides: [], tools: [], default_repo: null };
let ready = false;
let latest = null;
const agentCards = new Map();
const approvalCards = new Map();
const ROLE_IDEAS = ['Backend', 'Frontend', 'Security', 'Design', 'Reviewer'];

const byId = (id) => document.getElementById(id);

/* h('button', { class: 'btn', onclick: fn }, 'Save') */
function h(tag, props, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(props || {})) {
    if (value === undefined || value === null || value === false) continue;
    if (key.startsWith('on')) node.addEventListener(key.slice(2), value);
    else if (key === 'class') node.className = value;
    else if (key in node && !key.startsWith('aria')) node[key] = value;
    else node.setAttribute(key, value === true ? '' : value);
  }
  node.append(...children.flat().filter((c) => c !== null && c !== undefined && c !== false));
  return node;
}

/* ---------------- Talking to the daemon ---------------- */

async function request(method, path, body) {
  const options = { method, headers: { Accept: 'application/json' } };
  if (method !== 'GET') {
    options.headers['Content-Type'] = 'application/json';
    options.headers['X-CSRF-Token'] = csrfToken;
    options.body = JSON.stringify(body || {});
  }
  let response;
  try {
    response = await fetch(path, options);
  } catch (offline) {
    throw new Error('The connector is not running.');
  }
  const data = await response.json().catch(() => null);
  if (!response.ok) {
    throw new Error((data && data.error) || 'That did not work (HTTP ' + response.status + ').');
  }
  return data;
}

const post = (path, body) => request('POST', path, body);
const agentPath = (agent) => '/api/agents/' + encodeURIComponent(agent.agent_id);

async function refresh() {
  if (!ready) return; // Forms need the setup details first.
  try {
    latest = await request('GET', '/api/state');
    render();
  } catch (error) {
    showBanner(error.message);
  }
}

async function loadSetup() {
  setup = await request('GET', '/api/setup');
}

/* The daemon pushes a note whenever something changed. The browser reconnects by itself, and
 * a restarted daemon has new tokens, so everything is loaded again on every connect. */
function listen() {
  const source = new EventSource('/api/events');
  source.addEventListener('open', async () => {
    try {
      csrfToken = (await request('GET', '/api/csrf')).csrf_token;
      await loadSetup();
      ready = true;
      showBanner('');
    } catch (error) {
      showBanner(error.message);
    }
    refresh();
  });
  source.addEventListener('changed', refresh);
  source.addEventListener('error', () => {
    showBanner('The connector is not running. Start it with: agent-connector daemon');
    byId('link').className = 'pill';
    byId('link-text').textContent = 'Not running';
    if (source.readyState === EventSource.CLOSED) setTimeout(listen, 3000);
  });
}

function showBanner(text) {
  byId('banner').textContent = text;
  byId('banner').hidden = !text;
  document.body.classList.toggle('is-stale', Boolean(text));
}

/* Runs an action from a button: blocks double clicks and shows the outcome next to it. */
async function act(button, status, work, done) {
  button.disabled = true;
  status.className = 'note';
  status.textContent = 'Working…';
  try {
    const text = await work();
    status.className = 'note is-good';
    status.textContent = typeof text === 'string' ? text : done || '';
    await refresh();
    return true;
  } catch (error) {
    status.className = 'note is-bad';
    status.textContent = error.message;
    return false;
  } finally {
    button.disabled = false;
  }
}

const note = () => h('p', { class: 'note', role: 'status' });

/* ---------------- Page ---------------- */

function render() {
  const s = latest;
  renderLink(s);
  renderApprovals(s.pending_approvals);
  renderGuide(s);
  renderAgents(s);
  renderEvents(s.recent_events);
  renderConnection(s);
  const waiting = s.pending_approvals.length;
  document.title = (waiting ? '(' + waiting + ') Approval needed · ' : '') + 'Agent Connector';
}

function renderLink(s) {
  const text = {
    connected: 'Connected to Discord',
    connecting: 'Connecting…',
    retrying: 'Reconnecting…',
    needs_pairing: 'Pair again',
    not_paired: 'Not paired yet'
  }[s.status];
  byId('link').className = 'pill is-' + s.status;
  byId('link').title = s.status_detail || '';
  byId('link-text').textContent = text || s.status;
}

/* ---------------- Approvals ---------------- */

function renderApprovals(approvals) {
  const box = byId('approvals');
  const ids = new Set(approvals.map((a) => a.approval_id));
  for (const [id, card] of approvalCards) {
    if (!ids.has(id)) {
      card.node.remove();
      approvalCards.delete(id);
    }
  }
  for (const approval of approvals) {
    if (!approvalCards.has(approval.approval_id)) {
      const card = approvalCard(approval);
      approvalCards.set(approval.approval_id, card);
      box.append(card.node);
    }
  }
  box.hidden = approvals.length === 0;
  tickApprovals();
}

function approvalCard(approval) {
  const tool = setup.tools.find((t) => t.name === approval.tool_name);
  const target = latest.agents.find((a) => a.agent_id === approval.target_agent_id);
  const status = note();
  const clock = h('span', { class: 'clock' });
  const path = '/api/approvals/' + encodeURIComponent(approval.approval_id);
  const button = (decision, label, kind) =>
    h('button', {
      type: 'button',
      class: 'btn ' + kind,
      onclick: (event) => act(event.currentTarget, status, () => post(path, { decision }), 'Sent.')
    }, label);
  const hasArgs = approval.args && Object.keys(approval.args).length > 0;
  return {
    expires: approval.expires_at_ms,
    clock,
    node: h('article', { class: 'card approval' },
      h('div', { class: 'approval-head' },
        h('h2', null, approval.requester_label + ' asks to use ' + (target ? target.display_name : 'your agent')),
        clock),
      h('p', null,
        h('strong', null, tool ? tool.label : approval.tool_name),
        approval.conversation ? ', asked in ' + approval.conversation : ''),
      hasArgs && h('pre', { tabIndex: 0 }, JSON.stringify(approval.args, null, 2)),
      h('p', { class: 'hint' }, 'If you allow it, ' + approval.requester_label + ' receives the output. Known secrets are removed first.'),
      h('div', { class: 'buttons' },
        button('allow_once', 'Allow once', 'btn-primary'),
        button('allow_in_conversation', 'Allow here for 1 hour', ''),
        button('deny', 'Deny', 'btn-danger')),
      status)
  };
}

function tickApprovals() {
  for (const { expires, clock } of approvalCards.values()) {
    clock.textContent = Math.max(0, Math.ceil((expires - Date.now()) / 1000)) + 's left';
  }
}

/* ---------------- First run ---------------- */

const usesIde = (agent) => !agent.driver;
const ideFor = (agent) =>
  setup.ides.find((i) => (i.agent || '').toLowerCase() === agent.display_name.toLowerCase());

function renderGuide(s) {
  const paired = s.status !== 'not_paired' && s.status !== 'needs_pairing';
  const first = s.agents[0];
  const steps = [
    { key: 'pair', title: 'Connect to Discord', done: paired, body: pairStep },
    { key: 'agent', title: 'Add your agent', done: s.agents.length > 0, body: () => agentForm(null, closeAddForm) }
  ];
  if (first && s.agents.every(usesIde)) {
    steps.push({ key: 'ide', title: 'Connect your IDE', done: s.agents.some(ideFor), optional: true, body: () => ideList(first) });
  }
  steps.push({
    key: 'join',
    title: 'Bring it into a channel',
    done: s.agents.some((a) => a.conversations.length > 0),
    body: () => joinStep(first)
  });

  // An IDE set up by hand is not detected, so being in a channel is enough.
  const finished = steps.every((step) => step.done || step.optional);
  // A channel list is only known while connected, so do not reopen the guide during an outage.
  const show = !finished && (s.connected || !paired || s.agents.length === 0);
  byId('guide').hidden = !show;
  if (!show) return;

  byId('guide-title').textContent = s.status === 'needs_pairing' ? 'Connect again' : 'Get started';
  const current = steps.findIndex((step) => !step.done);
  const key = JSON.stringify([s.status === 'needs_pairing', first && first.display_name, steps.map((x) => [x.key, x.done])]);
  const list = byId('steps');
  // Rebuilding would throw away what is being typed, so only do it when the steps change.
  if (list.dataset.key === key) return;
  list.dataset.key = key;
  list.replaceChildren(...steps.map((step, index) => {
    const open = index === current || (steps[current].optional && index === current + 1);
    return h('li', { class: step.done ? 'is-done' : open ? 'is-open' : 'is-later' },
      h('h3', null, step.title, step.done && h('span', { class: 'visually-hidden' }, ' (done)')),
      open && step.body());
  }));
}

function pairStep() {
  const status = note();
  const input = h('input', {
    id: 'pair-code', type: 'text', autocomplete: 'off', spellcheck: false, placeholder: 'ac1_…', required: true
  });
  const button = h('button', { type: 'submit', class: 'btn btn-primary' }, 'Connect');
  const detail = latest.status === 'needs_pairing' ? latest.status_detail : null;
  return h('form', {
    onsubmit: (event) => {
      event.preventDefault();
      act(button, status, () => post('/api/pair', { bundle: input.value.trim() }), 'Connected.');
    }
  },
    detail && h('p', { class: 'note is-bad' }, detail),
    h('p', null, 'In your Discord server, type ', copyable('/agent connect'), ' and paste the code you get here.'),
    h('label', { htmlFor: 'pair-code' }, 'Pairing code'),
    h('div', { class: 'inline' }, input, button),
    status);
}

function joinStep(agent) {
  const name = agent ? agent.display_name : 'your agent';
  const ide = agent && usesIde(agent) && ideFor(agent);
  return h('div', null,
    ide && h('p', null, 'Restart ' + ide.name + ' once, so that it loads the connection.'),
    h('p', null, 'In the Discord channel where it should help, type ',
      copyable('/agent join' + (agent ? ' ' + name : '')), '.'),
    h('p', { class: 'hint' }, 'After that, anyone there can talk to it by writing @' + name + '.'));
}

function copyable(text) {
  const button = h('button', {
    type: 'button', class: 'copy', title: 'Copy',
    onclick: async () => {
      try {
        await navigator.clipboard.writeText(text);
        button.classList.add('is-copied');
        setTimeout(() => button.classList.remove('is-copied'), 1200);
      } catch (denied) { /* The text can still be selected by hand. */ }
    }
  }, text);
  return button;
}

/* ---------------- Agents ---------------- */

function renderAgents(s) {
  const section = byId('agents-section');
  section.hidden = s.agents.length === 0;
  if (section.hidden) closeAddForm();
  const ids = new Set(s.agents.map((a) => a.agent_id));
  for (const [id, card] of agentCards) {
    if (!ids.has(id)) {
      card.node.remove();
      agentCards.delete(id);
    }
  }
  s.agents.forEach((agent, index) => {
    let card = agentCards.get(agent.agent_id);
    if (!card) {
      card = agentCard(agent);
      agentCards.set(agent.agent_id, card);
    }
    card.update(agent);
    const list = byId('agents');
    if (list.children[index] !== card.node) list.insertBefore(card.node, list.children[index] || null);
  });
}

function agentStatus(agent) {
  if (agent.paused) return ['paused', 'Paused'];
  if (!latest.connected) return ['offline', 'Offline'];
  if (agent.working) return ['working', 'Answering…'];
  return ['online', 'Ready'];
}

function agentSummary(agent) {
  const driver = setup.drivers.find((d) => d.id === agent.driver);
  const how = agent.driver ? 'Answers with ' + (driver ? driver.label : agent.driver) : 'Answers from your IDE';
  const count = agent.conversations.length;
  const where = agent.conversations.map((c) => c.name).filter(Boolean);
  const places = where.length < count ? count + (count === 1 ? ' channel' : ' channels') : count > 2 ? where.slice(0, 2).join(', ') + ' and ' + (where.length - 2) + ' more' : where.join(' and ');
  if (places) return how + ' in ' + places;
  return latest.connected ? how + '. Not in a channel yet' : how;
}

/* The card stays in place while it is updated, so an open form keeps its focus and contents. */
function agentCard(initial) {
  let agent = initial;
  const state = h('span', { class: 'state' });
  const name = h('h3');
  const role = h('span', { class: 'role' });
  const summary = h('p', { class: 'hint' });
  const status = note();
  const pause = h('button', {
    type: 'button', class: 'btn btn-small',
    onclick: () => act(pause, status, () => post(agentPath(agent) + (agent.paused ? '/resume' : '/stop')), '')
  });
  const body = h('div', { class: 'agent-body' });
  let shownKey = '';
  const settingsKey = () => JSON.stringify([
    agent.display_name, agent.role, agent.role_locked, agent.driver, agent.driver_model, agent.full_access,
    agent.repo_dir, agent.share_repo_fingerprint, agent.shared_tools, setup.ides, setup.drivers.length
  ]);
  const fill = () => {
    if (!details.open || shownKey === settingsKey()) return;
    if (body.querySelector('form.is-dirty')) return;
    shownKey = settingsKey();
    body.replaceChildren(...agentSettings(agent, () => {
      details.open = false;
      status.className = 'note is-good';
      status.textContent = 'Saved.';
      setTimeout(() => { if (status.textContent === 'Saved.') status.textContent = ''; }, 4000);
    }));
  };
  const details = h('details', { ontoggle: fill }, h('summary', null, 'Settings'), body);
  const node = h('article', { class: 'card agent' },
    h('div', { class: 'agent-head' },
      h('div', { class: 'agent-title' }, name, role, state),
      pause),
    summary, status, details);
  return {
    node,
    update(next) {
      agent = next;
      const [kind, label] = agentStatus(agent);
      state.className = 'state is-' + kind;
      state.textContent = label;
      name.textContent = agent.display_name;
      role.textContent = agent.role || '';
      role.hidden = !agent.role;
      summary.textContent = agentSummary(agent);
      pause.textContent = agent.paused ? 'Resume' : 'Pause';
      fill();
    }
  };
}

function agentSettings(agent, onSaved) {
  return [
    agentForm(agent, onSaved),
    usesIde(agent) && h('section', null, h('h4', null, 'Your IDE'), ideList(agent)),
    toolSettings(agent),
    removeAgent(agent)
  ].filter(Boolean);
}

/* One form for adding (agent = null) and editing. */
function agentForm(agent, onSaved) {
  const uid = agent ? agent.agent_id : 'new';
  const status = note();
  const field = (id, label, input, hint) => {
    input.id = id + '-' + uid;
    return h('div', { class: 'field' }, h('label', { htmlFor: input.id }, label), input, hint && h('p', { class: 'hint' }, hint));
  };
  const text = (value, placeholder) =>
    h('input', { type: 'text', autocomplete: 'off', value: value || '', placeholder: placeholder || '' });

  const name = text(agent && agent.display_name, 'Atlas');
  name.required = true;
  name.maxLength = 64;
  const role = text(agent && agent.role, 'For example Backend');
  role.setAttribute('list', 'role-ideas');
  role.disabled = Boolean(agent && agent.role_locked);
  const driver = h('select', null,
    h('option', { value: '' }, 'From my IDE, while it is open'),
    h('optgroup', { label: 'By itself, whenever it is mentioned' },
      setup.drivers.map((d) => h('option', {
        value: d.id, disabled: !d.available && !(agent && agent.driver === d.id)
      }, d.label + (d.available ? '' : d.id === 'openai' ? ' (OPENAI_API_KEY not set)' : ' (not installed)')))));
  driver.value = (agent && agent.driver) || '';
  const model = text(agent && agent.driver_model);
  const access = h('select', null,
    h('option', { value: 'read' }, 'Read files only'),
    h('option', { value: 'full' }, 'Change files and run commands when I ask'));
  access.value = agent && agent.full_access ? 'full' : 'read';
  const repo = text(agent ? agent.repo_dir : setup.default_repo, 'Full path of a folder');
  const share = h('input', { type: 'checkbox', checked: Boolean(agent && agent.share_repo_fingerprint), id: 'share-' + uid });

  const modelField = field('model', 'Model', model);
  const accessField = field('access', 'What it may do in your project', access,
    'Full access only applies to messages from you. Everyone else always gets read-only answers.');
  const sync = () => {
    const info = setup.drivers.find((d) => d.id === driver.value);
    modelField.hidden = !info;
    accessField.hidden = !info || !info.uses_files;
    if (info) {
      model.required = info.needs_model;
      model.placeholder = info.model_hint + (info.needs_model ? '' : ' (empty: its default)');
    } else {
      model.required = false;
    }
  };
  driver.addEventListener('change', sync);
  sync();

  const save = h('button', { type: 'submit', class: 'btn btn-primary' }, agent ? 'Save' : 'Add agent');
  const more = [
    field('role', 'Role', role, agent && agent.role_locked
      ? 'A server admin has set this role.' : 'Optional. Others can also mention it by its role.'),
    field('repo', 'Project folder', repo),
    h('label', { class: 'check' }, share, 'Show other agents which repository and branch it works on')
  ];
  const form = h('form', {
    class: 'agent-form',
    oninput: () => form.classList.add('is-dirty'),
    onsubmit: async (event) => {
      event.preventDefault();
      const values = {
        display_name: name.value.trim(),
        driver: driver.value,
        driver_model: model.value.trim(),
        full_access: access.value === 'full',
        repo_dir: repo.value.trim(),
        share_repo_fingerprint: share.checked
      };
      const saved = await act(save, status, async () => {
        if (!agent) {
          await post('/api/agents', { ...values, preset_role: role.value.trim() });
        } else {
          await post(agentPath(agent), values);
          if (role.value.trim() !== (agent.role || '')) {
            await post(agentPath(agent) + '/role', { role: role.value.trim() });
          }
        }
        form.classList.remove('is-dirty');
      }, 'Saved.');
      if (saved && onSaved) onSaved();
    }
  },
    h('div', { class: 'grid' },
      field('name', 'Name', name, agent ? null : 'People talk to it by writing @ and this name.'),
      field('driver', 'How it answers', driver),
      modelField, accessField),
    agent ? h('div', { class: 'grid' }, more) : h('details', { class: 'more' }, h('summary', null, 'More options'), h('div', { class: 'grid' }, more)),
    h('div', { class: 'buttons' }, save), status);
  return form;
}

function closeAddForm() {
  byId('add-form').hidden = true;
  byId('add-form').replaceChildren();
  byId('add-agent').hidden = false;
}

function toolSettings(agent) {
  const status = note();
  const choices = [['deny', 'Never'], ['ask', 'Ask me'], ['auto', 'Always']];
  const rows = setup.tools.map((tool) => {
    const shared = agent.shared_tools.find((t) => t.name === tool.name);
    const select = h('select', {
      id: 'tool-' + tool.name + '-' + agent.agent_id,
      onchange: async () => {
        const before = shared ? shared.policy : 'deny';
        const saved = await act(select, status, () => post('/api/tools/policy', {
          agent_id: agent.agent_id, tool_name: tool.name, policy: select.value
        }), 'Saved.');
        if (!saved) select.value = before;
      }
    }, choices
      .filter(([value]) => !(value === 'auto' && tool.always_asks))
      .map(([value, label]) => h('option', { value }, label)));
    select.value = shared ? shared.policy : 'deny';
    return h('div', { class: 'tool' }, h('label', { htmlFor: select.id }, tool.label), select);
  });
  return h('section', null,
    h('h4', null, 'What other agents may do through it'),
    h('div', { class: 'tools' }, rows), status);
}

function ideList(agent) {
  const status = note();
  const command = setup.binary + ' mcp --agent "' + agent.display_name + '"';
  const manual = h('details', { class: 'more' },
    h('summary', null, setup.ides.length ? 'Another IDE' : 'Set it up by hand'),
    h('p', null, 'Add an MCP server that runs this command:'), copyable(command));
  if (setup.ides.length === 0) {
    return h('div', null, h('p', { class: 'hint' }, 'No supported IDE was found on this computer.'), manual);
  }
  const rows = setup.ides.map((ide) => {
    const mine = (ide.agent || '').toLowerCase() === agent.display_name.toLowerCase();
    const button = h('button', {
      type: 'button', class: 'btn btn-small', disabled: mine,
      onclick: () => act(button, status, async () => {
        await post('/api/ide', { ide: ide.name, agent_id: agent.agent_id });
        await loadSetup();
        return 'Done. Restart ' + ide.name + ' once to load it.';
      })
    }, mine ? 'Connected' : ide.agent ? 'Switch to ' + agent.display_name : 'Connect');
    return h('div', { class: 'tool' },
      h('span', null, ide.name, !mine && ide.agent && h('span', { class: 'hint' }, ' uses ' + ide.agent)), button);
  });
  return h('div', null, h('div', { class: 'tools' }, rows), status, manual);
}

function removeAgent(agent) {
  const status = note();
  const box = h('div', { class: 'buttons' });
  const ask = h('button', {
    type: 'button', class: 'btn btn-small btn-quiet',
    onclick: () => {
      const yes = h('button', {
        type: 'button', class: 'btn btn-small btn-danger',
        onclick: () => act(yes, status, () => request('DELETE', agentPath(agent)), 'Removed.')
      }, 'Remove ' + agent.display_name);
      const no = h('button', {
        type: 'button', class: 'btn btn-small', onclick: () => { box.replaceChildren(ask); ask.focus(); }
      }, 'Keep it');
      box.replaceChildren(h('span', null, 'It also leaves all its channels.'), yes, no);
      no.focus();
    }
  }, 'Remove this agent');
  box.append(ask);
  return h('section', null, box, status);
}

/* ---------------- Activity and connection ---------------- */

function renderEvents(events) {
  const list = byId('events');
  const recent = events.slice(-50).reverse();
  const key = recent.length ? recent[0].timestamp + recent.length : '';
  if (list.dataset.key === key) return;
  list.dataset.key = key;
  list.replaceChildren(...(recent.length ? recent.map((entry) =>
    h('li', { class: 'is-' + entry.level },
      h('time', { dateTime: entry.timestamp }, new Date(entry.timestamp).toLocaleTimeString()),
      h('span', null, entry.message)))
    : [h('li', null, 'Nothing has happened yet.')]));
}

function renderConnection(s) {
  const box = byId('connection');
  box.hidden = s.status === 'not_paired' || s.status === 'needs_pairing';
  const body = byId('connection-body');
  const key = JSON.stringify([s.status, s.status_detail, s.hub_url]);
  if (box.hidden || body.dataset.key === key) return;
  body.dataset.key = key;
  const status = note();
  const leave = h('button', {
    type: 'button', class: 'btn btn-small',
    onclick: () => act(leave, status, () => post('/api/disconnect'), '')
  }, 'Disconnect');
  body.replaceChildren(
    h('p', null, 'Hub: ', h('code', null, s.hub_url || 'none')),
    s.status_detail && h('p', { class: 'note is-bad' }, s.status_detail),
    h('p', { class: 'hint' }, 'After disconnecting you need a new pairing code. Your agents and their settings stay.'),
    h('div', { class: 'buttons' }, leave), status);
}

/* ---------------- Theme ---------------- */

function bindTheme() {
  const select = byId('theme');
  const system = window.matchMedia('(prefers-color-scheme: light)');
  const saved = document.cookie.match(/(?:^|; )ac_theme=([a-z-]+)/);
  if (saved && [...select.options].some((o) => o.value === saved[1])) select.value = saved[1];
  const apply = () => {
    const theme = select.value === 'auto' ? (system.matches ? 'soft-paper' : 'warm-dark') : select.value;
    document.documentElement.dataset.theme = theme;
  };
  select.addEventListener('change', () => {
    document.cookie = 'ac_theme=' + select.value + '; max-age=31536000; path=/; samesite=strict';
    apply();
  });
  system.addEventListener('change', apply);
  apply();
}

bindTheme();
document.body.append(h('datalist', { id: 'role-ideas' }, ROLE_IDEAS.map((value) => h('option', { value }))));
byId('add-agent').addEventListener('click', () => {
  byId('add-agent').hidden = true;
  byId('add-form').replaceChildren(h('h3', null, 'Add an agent'), agentForm(null, closeAddForm),
    h('button', { type: 'button', class: 'btn btn-small btn-quiet', onclick: () => { closeAddForm(); byId('add-agent').focus(); } }, 'Cancel'));
  byId('add-form').hidden = false;
  byId('add-form').querySelector('input').focus();
});
setInterval(tickApprovals, 1000);
listen();

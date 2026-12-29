'use strict';

const byId = id => document.getElementById(id);
const percent = ratio => Number((ratio * 100).toFixed(1)) + '%';
const time = timestamp => new Date(timestamp).toLocaleTimeString();
const svgNS = byId('dag').namespaceURI;

// Names, log lines, stack frames and REST errors are untrusted text.
function element(tag, text = '', className = '') {
  const el = document.createElement(tag);
  el.textContent = text;
  if (className) el.className = className;
  return el;
}

function svg(tag, attributes, text) {
  const node = document.createElementNS(svgNS, tag);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  if (text !== undefined) node.textContent = text;
  return node;
}

function icon(name) {
  const image = svg('svg', { class: 'icon', 'aria-hidden': true });
  image.append(svg('use', { href: '#' + name }));
  return image;
}

function badge(state) {
  const label = element('span', state.toUpperCase(), 'badge');
  label.dataset.state = label.textContent;
  return label;
}

async function readResponse(response) {
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    throw new Error(error?.errors?.join(' · ') || 'HTTP ' + response.status);
  }
  return response.headers.get('Content-Type')?.startsWith('text/plain')
    ? response.text() : response.json();
}

const request = (path, options) => fetch(path, options).then(readResponse);

function setTheme(theme) {
  document.documentElement.dataset.theme = theme;
  const dark = theme === 'dark';
  byId('theme').querySelector('use').setAttribute('href', dark ? '#sun' : '#moon');
  byId('theme').title = dark ? 'Use light theme' : 'Use dark theme';
}
let theme = matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
try { theme = localStorage.getItem('flink-theme') || theme; } catch { /* Storage disabled. */ }
setTheme(theme);
byId('theme').onclick = () => {
  theme = theme === 'light' ? 'dark' : 'light';
  setTheme(theme);
  try { localStorage.setItem('flink-theme', theme); } catch { /* This tab only. */ }
};

// Route changes and manual refreshes supersede any reads still in flight.
const pages = {
  overview: ['overview', 'Cluster overview'],
  jobs: ['explorer', 'Job explorer'],
  logs: ['logs', 'Logs'],
  submit: ['submit', 'Submit JobGraph']
};
let page, resource, refreshId = 0;
let timer;
let firstOverview = initialOverview;

function navigate() {
  const [name, value] = location.hash.slice(1).split('/');
  page = Object.hasOwn(pages, name) ? name : 'overview';
  resource = value || '';
  const [section, heading] = pages[page];
  for (const [id] of Object.values(pages)) byId(id).hidden = id !== section;
  for (const link of document.querySelectorAll('nav a')) {
    if (link.hash === '#' + page) link.setAttribute('aria-current', 'page');
    else link.removeAttribute('aria-current');
  }
  byId('heading').textContent = heading;
  byId('refresh-tools').hidden = page === 'submit';
  byId('auto-refresh').hidden = page !== 'overview';
  byId('diagnostics').hidden = true;
  byId('job-select').replaceChildren();
  byId('no-plan').hidden = true;
  lines = [];
  for (const id of ['job-state', 'job-id', 'duration', 'log-lines', 'line-count']) {
    byId(id).textContent = '';
  }
  window.scrollTo(0, 0);
  refresh();
}

function scheduleRefresh() {
  clearTimeout(timer);
  const seconds = Number(byId('interval').value);
  if (page === 'overview' && seconds && !byId('refresh').disabled) {
    timer = setTimeout(refresh, seconds * 1000);
  }
}

function showError(error) {
  byId('error').textContent = error.message;
  byId('error').hidden = false;
}

async function refresh() {
  const id = ++refreshId;
  clearTimeout(timer);
  byId('error').hidden = true;
  if (page === 'submit') return;
  byId('refresh').disabled = true;
  byId('updated').textContent = 'Updating…';
  try {
    if (page === 'overview') await loadOverview(id);
    else if (page === 'jobs') await loadJob(id);
    else if (page === 'logs') await loadLogs(id);
    if (id === refreshId) byId('updated').textContent = 'Updated ' + time(Date.now());
  } catch (error) {
    if (id !== refreshId) return;
    byId('updated').textContent = 'Refresh failed';
    showError(error);
  } finally {
    if (id === refreshId) {
      byId('refresh').disabled = false;
      scheduleRefresh();
    }
  }
}

byId('interval').onchange = scheduleRefresh;
byId('refresh').onclick = refresh;
window.addEventListener('hashchange', navigate);

// Cluster and jobs overview
let jobs = [];
const cancelling = new Set();

async function listJobs() {
  // The embedded table uses the snapshot pointers provided by /jobs.
  const list = await readResponse(await legacyJobs());
  return list.jobs;
}

async function clusterOverview() {
  const pending = firstOverview;
  firstOverview = null;
  const overview = await readResponse(await pending || await fetch('/overview'));
  byId('version').textContent = 'Flink ' + overview['flink-version'];
  return overview;
}

async function listManagers(id) {
  try {
    return (await request('/taskmanagers')).taskmanagers;
  } catch (error) {
    // The overview and JobManager log are still useful if worker discovery fails.
    if (id === refreshId) showError(error);
    return [];
  }
}

async function loadOverview(id) {
  const [cluster, list, taskmanagers] = await Promise.all([
    clusterOverview(), listJobs(), listManagers(id)
  ]);
  if (id !== refreshId) return;
  byId('tm-count').textContent = cluster.taskmanagers;
  byId('worker-logs').href = taskmanagers.length
    ? '#logs/' + encodeURIComponent(taskmanagers[0].id) : '#logs';

  const colors = { running: 'green', finished: 'indigo', failed: 'red', cancelled: 'slate' };
  let total = 0;
  for (const status of Object.keys(colors)) {
    const count = cluster['jobs-' + status];
    byId(status).textContent = count;
    total += count;
  }
  byId('total').textContent = total;
  const segments = [];
  let start = 0;
  for (const [status, color] of Object.entries(colors)) {
    const count = cluster['jobs-' + status];
    if (!count) continue;
    const end = start + count / total;
    segments.push('var(--' + color + ') ' + start + 'turn ' + end + 'turn');
    start = end;
  }
  byId('ring').style.background = total ? 'conic-gradient(' + segments.join(',') + ')' : '';

  const slots = cluster['slots-total'];
  const free = cluster['slots-available'];
  const used = slots - free;
  byId('free').textContent = free;
  byId('capacity').textContent = '/ ' + slots;
  byId('used').textContent = used + ' in use';
  byId('utilization').textContent = slots ? percent(used / slots) + ' used' : 'No slots';
  const bar = byId('slot-bar');
  bar.replaceChildren();
  if (slots > 40) {
    bar.style.background = 'linear-gradient(to right, var(--indigo) ' + percent(used / slots) + ', var(--track) 0)';
  } else {
    bar.style.background = '';
    for (let i = 0; i < slots; i++) bar.append(element('span', '', i < used ? 'used' : ''));
  }

  jobs = list;
  const filter = byId('status-filter');
  const selected = filter.value;
  const states = new Set(jobs.map(job => job.status));
  if (selected) states.add(selected);
  filter.replaceChildren(new Option('All statuses', ''));
  for (const state of [...states].sort()) filter.add(new Option(state, state));
  filter.value = selected;
  renderJobs();
}

function emptyJobs(container) {
  const link = element('a', 'Submit a JobGraph');
  link.href = '#submit';
  container.replaceChildren('No jobs submitted yet.', link);
  container.hidden = false;
}

function renderJobs() {
  const query = byId('job-filter').value.toLowerCase().trim();
  const status = byId('status-filter').value;
  const rows = byId('jobs');
  rows.replaceChildren();
  for (const job of jobs) {
    if (status && job.status !== status) continue;
    if (!(job.name + ' ' + job.id).toLowerCase().includes(query)) continue;
    const row = rows.insertRow();
    const link = element('a', job.name || job.id, 'job-link');
    link.prepend(icon('flow'));
    link.href = '#jobs/' + job.id;
    row.insertCell().append(link);
    row.insertCell().append(badge(job.status));
    row.insertCell().append(element('code', job.id));
    const latest = job['latest-checkpoint'];
    row.insertCell().textContent = latest ? '#' + latest['checkpoint-id'] : '—';
    const actions = element('div', '', 'tools');
    if (job.status === 'RUNNING') {
      const button = element('button', 'Cancel', 'cancel');
      button.prepend(icon('stop'));
      button.disabled = cancelling.has(job.id);
      button.onclick = () => cancelJob(job);
      actions.append(button);
    }
    actions.append(icon('chevron'));
    row.insertCell().append(actions);
    row.onclick = event => {
      if (!event.target.closest('button, a') && !window.getSelection().toString()) location.hash = link.hash;
    };
  }
  byId('job-count').textContent = rows.rows.length;
  const empty = byId('empty-jobs');
  empty.hidden = rows.rows.length > 0;
  if (!jobs.length) emptyJobs(empty);
  else if (!rows.rows.length) empty.textContent = 'No jobs match these filters.';
}

async function cancelJob(job) {
  if (cancelling.has(job.id) || !confirm('Cancel job “' + job.name + '”?\n' + job.id)) return;
  cancelling.add(job.id);
  renderJobs();
  try {
    await request('/jobs/' + job.id + '?mode=cancel', { method: 'PATCH' });
    if (page === 'overview') await refresh();
  } catch (error) {
    if (page === 'overview') showError(error);
  } finally {
    cancelling.delete(job.id);
    renderJobs();
  }
}
byId('job-filter').oninput = renderJobs;
byId('status-filter').onchange = renderJobs;

// Job details and SVG topology
let selectedVertex;
let scale = 1;
const canvas = byId('canvas');
const dag = byId('dag');

async function loadJob(id) {
  const list = await listJobs();
  if (id !== refreshId) return;
  const picker = byId('job-select');
  picker.replaceChildren();
  for (const job of list) picker.add(new Option(job.name + ' · ' + job.id.slice(0, 8), job.id));
  if (!resource && !list.length) {
    byId('diagnostics').hidden = true;
    emptyJobs(byId('no-plan'));
    return;
  }
  if (!resource) {
    resource = (list.find(job => job.status === 'RUNNING') || list[0]).id;
    history.replaceState(null, '', '#jobs/' + resource);
  }
  if (!/^[a-f0-9]{32}$/i.test(resource)) throw new Error('Invalid job ID');
  picker.value = resource;
  const path = '/jobs/' + resource;
  const [details, { plan }] = await Promise.all([request(path), request(path + '/plan')]);
  if (id !== refreshId) return;
  if (!picker.value) picker.add(new Option(plan.name, resource, false, true));
  byId('job-state').replaceChildren(badge(details.state));
  byId('job-id').textContent = details.jid;
  const seconds = Math.floor(details.duration / 1000);
  byId('duration').textContent = seconds < 0 ? '' :
    'Duration ' + Math.floor(seconds / 3600) + 'h ' + Math.floor(seconds / 60) % 60 + 'm ' + seconds % 60 + 's';
  byId('no-plan').hidden = plan.nodes.length > 0;
  byId('no-plan').textContent = 'No operators in this plan.';
  byId('diagnostics').hidden = !plan.nodes.length;
  if (!plan.nodes.length) return;
  byId('plan-info').textContent = plan.type + ' · ' + plan.nodes.length + ' operators';
  drawPlan(plan.nodes);
  selectVertex(plan.nodes.find(node => node.id === selectedVertex) || plan.nodes[0]);
}

byId('job-select').onchange = event => { location.hash = '#jobs/' + event.target.value; };

// Level is the longest path from a source. Count edges, including parallel inputs,
// so joins are placed only after all producers, regardless of plan array order.
function layoutPlan(nodes) {
  const vertices = new Map(nodes.map(node => [node.id, {
    node, level: 0, remaining: node.inputs.length, outputs: []
  }]));
  const ready = [];
  for (const target of vertices.values()) {
    if (!target.remaining) ready.push(target);
    for (const input of target.node.inputs) {
      const producer = vertices.get(input.id);
      if (!producer) throw new Error('Unknown producer in job plan');
      producer.outputs.push({ target, input });
    }
  }
  const layers = [];
  for (const source of ready) {
    (layers[source.level] ??= []).push(source);
    for (const { target } of source.outputs) {
      target.level = Math.max(target.level, source.level + 1);
      if (--target.remaining === 0) ready.push(target);
    }
  }
  if (ready.length !== nodes.length) throw new Error('Cycle in job plan');
  return layers;
}

const cardWidth = 196;
const gap = 218;

function drawPlan(nodes) {
  const layers = layoutPlan(nodes);
  const edges = layers.map(() => []);
  const bypass = [];
  let height = 182;
  for (const layer of layers) {
    height = Math.max(height, layer.length * 116 + 28);
    for (const source of layer) {
      for (const { target, input } of source.outputs) {
        const group = target.level === source.level + 1 ? edges[source.level] : bypass;
        group.push({ source, target, input });
      }
    }
    height = Math.max(height, edges[layer[0].level].length * 56 + 32);
  }
  const width = 56 + layers.length * cardWidth + (layers.length - 1) * gap;
  dag.setAttribute('viewBox', [0, 0, width, height + bypass.length * 54].join(' '));
  byId('nodes').replaceChildren();
  byId('links').replaceChildren();
  for (const layer of layers) {
    layer.forEach((vertex, index) => {
      vertex.x = 28 + vertex.level * (cardWidth + gap);
      vertex.y = height / 2 + (index - (layer.length - 1) / 2) * 116;
      drawVertex(vertex);
    });
  }
  // Each label gets a distinct lane. Edges spanning multiple layers go below
  // the cards so they never run through an intervening operator.
  for (const group of edges) {
    group.sort((a, b) => (a.source.y + a.target.y) - (b.source.y + b.target.y));
    group.forEach((edge, index) => {
      const y = height / 2 + (index - (group.length - 1) / 2) * Math.min(92, (height - 32) / group.length);
      drawEdge(edge, y);
    });
  }
  bypass.forEach((edge, index) => drawEdge(edge, height + index * 54 + 15));
  zoom(Math.max(.72, Math.min(1, canvas.clientWidth / width)));
}

function drawEdge({ source, target, input }, y) {
  const left = source.x + cardWidth;
  const right = target.x - 3;
  const mid = (left + right) / 2;
  const path = [
    'M', left, source.y, 'C', left + 34, source.y, left + 16, y, left + 46, y,
    'H', right - 46, 'C', right - 16, y, right - 34, target.y, right, target.y
  ].join(' ');
  byId('links').append(
    svg('path', { d: path }),
    svg('rect', { x: mid - 68, y: y - 20, width: 136, height: 40, rx: 5 }),
    svg('text', { x: mid, y: y - 3, class: 'strategy' }, input.ship_strategy),
    svg('text', { x: mid, y: y + 13 }, input.exchange)
  );
}

function drawVertex({ node, x, y }) {
  const group = svg('g', {
    class: 'vertex', transform: 'translate(' + x + ',' + (y - 43) + ')',
    role: 'button', tabindex: 0, 'aria-label': node.operator, 'data-id': node.id
  });
  const name = svg('text', { class: 'name', x: 14, y: 25 }, node.operator);
  const strategy = svg('text', { x: 14, y: 67 }, 'Strategy: ' + (node.operator_strategy || '—'));
  group.append(
    svg('title', {}, node.operator + ' · ' + node.id),
    svg('rect', { width: cardWidth, height: 86, rx: 9 }),
    name,
    svg('text', { x: 14, y: 47 }, 'Parallelism: ' + (node.parallelism < 0 ? '—' : node.parallelism)),
    strategy
  );
  byId('nodes').append(group);
  for (const label of [name, strategy]) {
    if (label.getComputedTextLength() > cardWidth - 28) {
      const index = label.getCharNumAtPosition(new DOMPoint(165, Number(label.getAttribute('y')) - 4));
      label.textContent = label.textContent.slice(0, index < 0 ? 12 : index) + '…';
    }
  }
  group.onclick = () => selectVertex(node);
  group.onkeydown = event => {
    if (event.key === 'Enter' || event.key === ' ') {
      event.preventDefault();
      selectVertex(node);
    }
  };
}

function zoom(factor) {
  scale = Math.min(2, Math.max(.1, factor));
  dag.setAttribute('width', dag.viewBox.baseVal.width * scale);
  dag.setAttribute('height', dag.viewBox.baseVal.height * scale);
}
byId('zoom-in').onclick = () => zoom(scale * 1.2);
byId('zoom-out').onclick = () => zoom(scale / 1.2);
byId('fit').onclick = () => zoom(canvas.clientWidth / dag.viewBox.baseVal.width);

// Vertex samples refresh independently, including when only the CPU type changes.
let vertexPath;
let pressureId = 0;
let flameId = 0;
let flameType = 'on_cpu';
let flameRoot;

function selectVertex(node) {
  selectedVertex = node.id;
  vertexPath = '/jobs/' + resource + '/vertices/' + node.id;
  for (const card of byId('nodes').children) {
    card.setAttribute('aria-pressed', card.dataset.id === node.id);
  }
  byId('operator').textContent = node.operator;
  byId('vertex-id').textContent = node.id;
  loadPressure();
  loadFlame();
}

async function loadPressure() {
  const id = ++pressureId;
  const container = byId('subtasks');
  byId('peak').replaceChildren();
  container.replaceChildren(element('p', 'Sampling…', 'empty'));
  try {
    const sample = await request(vertexPath + '/backpressure');
    if (id !== pressureId) return;
    const table = element('table');
    const head = table.createTHead().insertRow();
    for (const title of ['Subtask', 'Ratio', 'Idle', 'Busy']) head.append(element('th', title));
    const body = table.createTBody();
    // The API derives the operator level from the worst subtask.
    let peak = 0;
    for (const task of sample.subtasks) {
      peak = Math.max(peak, task.ratio);
      const row = body.insertRow();
      const level = task['backpressure-level'];
      row.insertCell().append('#' + task.subtask, badge(level));
      for (const [key, color] of [['ratio', level], ['idleRatio', 'idle'], ['busyRatio', 'busy']]) {
        const ratio = task[key];
        const bar = element('div', '', 'ratio ' + color);
        bar.style.setProperty('--ratio', percent(ratio));
        bar.title = key + ' = ' + ratio;
        bar.append(element('i'), element('span', percent(ratio)));
        row.insertCell().append(bar);
      }
    }
    byId('peak').replaceChildren('Peak ratio ' + percent(peak), badge(sample['backpressure-level']));
    byId('peak').title = 'Sampled ' + time(sample['end-timestamp']);
    container.replaceChildren(table);
  } catch (error) {
    if (id === pressureId) container.replaceChildren(element('p', error.message, 'empty error'));
  }
}

const frames = byId('frames');
const tooltip = byId('tooltip');
for (const button of document.querySelectorAll('#flamegraph .switch button')) {
  button.onclick = () => {
    flameType = button.value;
    for (const item of button.parentElement.children) item.setAttribute('aria-pressed', item === button);
    loadFlame();
  };
}

async function loadFlame() {
  const id = ++flameId;
  byId('reset').disabled = true;
  byId('sample-count').textContent = '';
  tooltip.hidden = true;
  frames.style.height = '';
  frames.textContent = 'Sampling…';
  try {
    const sample = await request(vertexPath + '/flamegraph?type=' + flameType);
    if (id !== flameId) return;
    flameRoot = sample.data;
    byId('sample-count').title = 'Sampled ' + time(sample.endTimestamp);
    renderFlame(flameRoot);
  } catch (error) {
    if (id === flameId) frames.replaceChildren(element('span', error.message, 'error'));
  }
}

function renderFlame(focus) {
  tooltip.hidden = true;
  frames.replaceChildren();
  byId('reset').disabled = focus === flameRoot;
  byId('sample-count').textContent = focus.value + ' of ' + flameRoot.value + ' samples';
  if (!focus.value) {
    frames.textContent = 'No samples available.';
    return;
  }
  let levels = 0;
  function drawFrame(frame, offset, depth) {
    if (!frame.value) return;
    levels = Math.max(levels, depth + 1);
    const block = element('button', frame.name);
    const description = frame.name + '\n' + frame.value + ' samples · ' + percent(frame.value / flameRoot.value) + ' of total';
    block.setAttribute('aria-label', description);
    block.style.left = 100 * offset / focus.value + '%';
    block.style.width = 100 * frame.value / focus.value + '%';
    block.style.bottom = 28 * depth + 'px';
    block.style.background = 'hsl(' + (14 + (depth * 10 + offset * 7) % 32) + ' 95% 72%)';
    const show = (x, y) => {
      tooltip.textContent = description;
      tooltip.hidden = false;
      tooltip.style.left = Math.min(x + 12, innerWidth - tooltip.offsetWidth - 8) + 'px';
      tooltip.style.top = Math.max(8, y - tooltip.offsetHeight - 10) + 'px';
    };
    block.onpointermove = event => show(event.clientX, event.clientY);
    block.onfocus = () => {
      const rect = block.getBoundingClientRect();
      show(rect.left, rect.top);
    };
    block.onpointerleave = block.onblur = () => { tooltip.hidden = true; };
    block.onclick = () => renderFlame(frame);
    frames.append(block);
    // Inclusive counts reserve any unsampled child width for the frame itself.
    for (const child of frame.children) {
      drawFrame(child, offset, depth + 1);
      offset += child.value;
    }
  }
  drawFrame(focus, 0, 0);
  frames.style.height = levels * 28 + 'px';
}
byId('reset').onclick = () => renderFlame(flameRoot);

// JobManager and TaskManager logs
let lines = [];
async function loadLogs(id) {
  if (!byId('tail').reportValidity()) throw new Error('Tail lines must be a non-negative integer.');
  const taskmanagers = await listManagers(id);
  if (id !== refreshId) return;
  const picker = byId('log-source');
  const manager = decodeURIComponent(resource);
  picker.replaceChildren(new Option('JobManager', ''));
  for (const tm of taskmanagers) picker.add(new Option('TaskManager · ' + tm.id, tm.id));
  if (manager && !taskmanagers.some(tm => tm.id === manager)) {
    picker.add(new Option('TaskManager · ' + manager, manager));
  }
  picker.value = manager;
  const path = manager ? '/taskmanagers/' + encodeURIComponent(manager) + '/log' : '/jobmanager/log';
  const text = await request(path + '?tail=' + byId('tail').valueAsNumber);
  if (id !== refreshId) return;
  lines = text.split(/\r?\n/);
  if (lines.at(-1) === '') lines.pop();
  filterLogs();
}

function filterLogs() {
  const query = byId('keyword').value.toLowerCase();
  const matches = lines.filter(line => line.toLowerCase().includes(query));
  byId('line-count').textContent = matches.length + ' / ' + lines.length + ' lines';
  const output = byId('log-lines');
  output.textContent = matches.length ? matches.join('\n') : (query ? 'No matching lines.' : 'Log is empty.');
  output.scrollTop = output.scrollHeight;
}

byId('log-source').onchange = event => {
  location.hash = event.target.value ? '#logs/' + encodeURIComponent(event.target.value) : '#logs';
};
byId('log-options').onsubmit = event => {
  event.preventDefault();
  refresh();
};
byId('tail').onchange = refresh;
byId('keyword').oninput = filterLogs;

// JobGraph submission
byId('example').onclick = () => {
  const graph = JSON.parse(byId('example-graph').textContent);
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  graph.job_id = Array.from(bytes, byte => byte.toString(16).padStart(2, '0')).join('');
  byId('graph').value = JSON.stringify(graph, null, 2);
  byId('result').hidden = true;
};

function submission() {
  const jobGraph = JSON.parse(byId('graph').value);
  if (!jobGraph || !Array.isArray(jobGraph.vertices)) throw new Error('Expected a JobGraph with a vertices array.');
  const parallelism = byId('parallelism').valueAsNumber;
  const fromSavepoint = byId('fromSavepoint').value.trim();
  const allowNonRestoredState = byId('allowNonRestoredState').checked;
  const dynamicProperties = Object.create(null);
  for (const line of byId('dynamicProperties').value.split('\n')) {
    if (!line.trim()) continue;
    const equal = line.indexOf('=');
    const key = line.slice(0, equal).trim();
    if (equal < 0 || !key) throw new Error('Enter one key=value pair per line.');
    dynamicProperties[key] = line.slice(equal + 1).trim();
  }
  const body = { jobGraph, allowNonRestoredState, dynamicProperties };
  if (parallelism) body.parallelism = parallelism;
  if (fromSavepoint) body.fromSavepoint = fromSavepoint;
  return body;
}

byId('job-form').onsubmit = async event => {
  event.preventDefault();
  const button = byId('submit-job');
  const result = byId('result');
  if (button.disabled) return;
  button.disabled = true;
  result.hidden = false;
  result.className = 'notice';
  result.textContent = 'Submitting…';
  try {
    const reply = await request('/jobs', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(submission())
    });
    const jobid = reply.jobid || reply.job_id;
    if (!jobid) throw new Error('The server did not return a job ID.');
    const link = element('a', 'View job DAG →');
    link.href = '#jobs/' + jobid;
    result.replaceChildren('Job accepted ', element('code', jobid), link);
  } catch (error) {
    result.classList.add('error');
    result.textContent = error.message;
  } finally {
    button.disabled = false;
  }
};

if (location.hash && location.hash !== '#overview') clusterOverview().catch(showError);
navigate();

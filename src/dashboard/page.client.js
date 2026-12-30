const REFRESH_MS = 5_000;
const LIMIT = 100;
const STATES = ['waiting', 'delayed', 'active', 'completed', 'failed'];
const TIME_TITLES = {
  waiting: 'Runs at',
  delayed: 'Runs at',
  active: 'Started',
  completed: 'Finished',
  failed: 'Finished',
};
const CONFIRM_CANCEL = 'Cancel this job? It is removed from the queue and never runs.';

let refreshes = 0;
let shown = '';

const byId = (id) => document.getElementById(id);
const hashOf = (view) => `#${new URLSearchParams(view)}`;

function currentView() {
  const { queue, state = 'failed', id } = Object.fromEntries(new URLSearchParams(location.hash.slice(1)));
  return { queue, state, id };
}

function element(tag, attributes, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  node.append(...children);
  return node;
}

function button({ text, label, key = label, action, query, question }) {
  const node = element('button', { type: 'button', 'aria-label': label, 'data-key': key }, text);
  node.addEventListener('click', () => {
    if (!question || confirm(question)) act({ label, action, query });
  });
  return node;
}

function time(ms) {
  if (ms === undefined) return '';
  const date = new Date(ms);
  return element('time', { datetime: date.toISOString() }, date.toLocaleString());
}

async function request({ path, query = {}, method = 'GET' }) {
  const response = await fetch(`${path}?${new URLSearchParams(query)}`, {
    method,
    headers: { 'X-Kiq-Dashboard': '1' },
  });
  const body = await response.json();
  return response.ok ? body : { problem: body.error, status: response.status };
}

function say({ id, text }) {
  if (byId(id).textContent !== text) byId(id).textContent = text;
}

async function act({ label, action, query }) {
  const outcome = await outcomeOf({ action, query });
  closeJob();
  await refresh();
  say({ id: 'message', text: `${label}: ${outcome}.` });
}

async function outcomeOf({ action, query }) {
  try {
    const { done, problem } = await request({ path: `api/${action}`, query, method: 'POST' });
    if (problem) return problem;
    return done ? 'done' : 'nothing changed, the job is in another state by now';
  } catch {
    return 'the server does not answer, try again';
  }
}

function queueRow({ queue: { name, counts, paused }, allowActions }) {
  const link = element(
    'a',
    { href: hashOf({ queue: name, state: 'failed' }), 'data-key': `queue ${name}` },
    name,
  );
  const cells = counts
    ? STATES.map((state) => countCell({ name, state, count: counts[state] }))
    : [element('td', { colspan: STATES.length, class: 'muted' }, 'Not tracked')];
  const status = paused ? element('span', { class: 'paused' }, 'Paused') : 'Running';
  const text = paused ? 'Resume' : 'Pause';
  const toggle = {
    text,
    label: `${text} ${name}`,
    key: `toggle ${name}`,
    action: text.toLowerCase(),
    query: { queue: name },
  };
  return element(
    'tr',
    {},
    element('th', { scope: 'row' }, link),
    ...cells,
    element('td', {}, status),
    element('td', { class: 'action' }, ...(allowActions ? [button(toggle)] : [])),
  );
}

function countCell({ name, state, count }) {
  const href = hashOf({ queue: name, state });
  const label = `${count} ${state} in ${name}`;
  const link = element(
    'a',
    { href, 'aria-label': label, 'data-key': `${name} ${state}` },
    count.toLocaleString(),
  );
  return element('td', { class: 'number' }, link);
}

function stateLink({ queue, state, selected }) {
  const count = queue.counts ? ` ${queue.counts[state].toLocaleString()}` : '';
  const current = state === selected ? { 'aria-current': 'page' } : {};
  const attributes = { href: hashOf({ queue: queue.name, state }), 'data-key': `state ${state}`, ...current };
  return element('a', attributes, `${state[0].toUpperCase()}${state.slice(1)}${count}`);
}

function jobButtons({ job, queue }) {
  const query = { queue, id: job.id };
  const buttons = [];
  if (job.state === 'failed') {
    buttons.push(button({ text: 'Retry', label: `Retry ${job.id}`, action: 'run', query }));
  }
  if (job.state === 'delayed') {
    buttons.push(button({ text: 'Run now', label: `Run ${job.id} now`, action: 'run', query }));
  }
  if (job.state === 'delayed' || job.state === 'waiting') {
    const label = `Cancel ${job.id}`;
    buttons.push(button({ text: 'Cancel', label, action: 'cancel', query, question: CONFIRM_CANCEL }));
  }
  return buttons;
}

function jobRow({ job, queue, allowActions }) {
  const href = hashOf({ queue, state: job.state, id: job.id });
  return element(
    'tr',
    {},
    element('th', { scope: 'row', class: 'id' }, element('a', { href, 'data-key': `job ${job.id}` }, job.id)),
    element('td', {}, job.name),
    element('td', { class: 'number' }, `${job.attemptsMade} of ${job.attempts}`),
    element('td', {}, time(job.createdAt)),
    element('td', {}, time(job.finishedAt ?? (job.state === 'active' ? job.startedAt : job.runAt))),
    element('td', { class: 'error' }, element('span', {}, job.error ?? '')),
    element('td', { class: 'action' }, ...(allowActions ? jobButtons({ job, queue }) : [])),
  );
}

function jobsNote({ jobs, problem, count, state }) {
  if (problem) return `These jobs can't be shown: ${problem}.`;
  if (jobs.length === 0) return `No ${state} jobs.`;
  if (jobs.length < LIMIT) return '';
  return `The oldest ${LIMIT} jobs${count === undefined ? '' : ` of ${count.toLocaleString()}`}.`;
}

function showJobs({ view, overview, list }) {
  const queue = overview.queues.find(({ name }) => name === view.queue);
  byId('jobs-section').hidden = !queue;
  if (!queue) return;
  const { jobs = [], problem } = list;
  byId('jobs-title').textContent = queue.name;
  byId('time-title').textContent = TIME_TITLES[view.state] ?? 'Time';
  byId('states').replaceChildren(...STATES.map((state) => stateLink({ queue, state, selected: view.state })));
  byId('jobs-note').textContent = jobsNote({
    jobs,
    problem,
    count: queue.counts?.[view.state],
    state: view.state,
  });
  byId('jobs-table').hidden = jobs.length === 0;
  const { allowActions } = overview;
  byId('jobs').replaceChildren(...jobs.map((job) => jobRow({ job, queue: queue.name, allowActions })));
}

function jobFields(job) {
  const fields = [
    ['Id', job.id],
    ['State', job.state],
    ['Attempts', `${job.attemptsMade} of ${job.attempts}`],
    ['Stalled', `${job.stalledCount} times`],
    ['Priority', job.priority?.toString()],
    ['Created', time(job.createdAt)],
    ['Runs at', job.state === 'waiting' || job.state === 'delayed' ? time(job.runAt) : undefined],
    ['Started', time(job.startedAt)],
    ['Finished', time(job.finishedAt)],
    ['Error', job.error && element('span', { class: 'error' }, job.error)],
    ...['data', 'progress', 'result', 'meta'].map((key) => [
      `${key[0].toUpperCase()}${key.slice(1)}`,
      job[key] === undefined
        ? undefined
        : element('pre', { tabindex: '0' }, JSON.stringify(job[key], null, 2)),
    ]),
  ];
  return fields
    .filter(([, value]) => value)
    .flatMap(([title, value]) => [element('dt', {}, title), element('dd', {}, value)]);
}

function showJob({ view, overview, detail }) {
  const dialog = byId('job');
  if (!detail) return dialog.close();
  const { job, problem } = detail;
  byId('job-title').textContent = job ? job.name : 'Job';
  byId('job-fields').replaceChildren(
    ...(job ? jobFields(job) : [element('dt', {}, 'Not shown'), element('dd', {}, problem)]),
  );
  const buttons = job && overview.allowActions ? jobButtons({ job, queue: view.queue }) : [];
  byId('job-actions').replaceChildren(...buttons);
  if (!dialog.open) dialog.showModal();
}

function focusOn({ place, key }) {
  const same = [...place.querySelectorAll('[data-key]')].find((node) => node.dataset.key === key);
  (same ?? place.querySelector('h2')).focus();
}

function closeJob() {
  byId('job').close();
  const { queue, state, id } = currentView();
  if (!id) return;
  location.hash = hashOf({ queue, state });
  focusOn({ place: byId('jobs-section'), key: `job ${id}` });
}

function keepFocus(render) {
  const { activeElement } = document;
  const { key } = activeElement.dataset;
  const place = activeElement.closest('dialog, section');
  render();
  if (key && !activeElement.isConnected) focusOn({ place, key });
}

async function load({ queue, state, id }) {
  const [overview, list, detail] = await Promise.all([
    request({ path: 'api/queues' }),
    queue && request({ path: 'api/jobs', query: { queue, state, limit: LIMIT } }),
    queue && id && request({ path: 'api/job', query: { queue, id } }),
  ]);
  return { overview, list, detail };
}

async function refresh() {
  refreshes += 1;
  const current = refreshes;
  const view = currentView();
  try {
    const loaded = await load(view);
    if (current !== refreshes) return;
    say({ id: 'problem', text: problemText(loaded.overview) });
    if (loaded.overview.problem) return;
    byId('updated').textContent = `Updated ${new Date().toLocaleTimeString()}`;
    const next = JSON.stringify({ view, loaded });
    if (next === shown) return;
    shown = next;
    keepFocus(() => {
      byId('queues').replaceChildren(
        ...loaded.overview.queues.map((queue) =>
          queueRow({ queue, allowActions: loaded.overview.allowActions }),
        ),
      );
      showJobs({ view, ...loaded });
      showJob({ view, ...loaded });
    });
  } catch {
    if (current !== refreshes) return;
    say({ id: 'problem', text: `Can't reach the dashboard. Trying again every 5 seconds.` });
  }
}

function problemText({ problem, status }) {
  if (!problem) return '';
  return status === 401
    ? 'You have no access. Sign in and reload the page.'
    : `Can't load the queues: ${problem}.`;
}

byId('close').addEventListener('click', closeJob);
byId('job').addEventListener('close', closeJob);
addEventListener('hashchange', refresh);
setInterval(() => {
  if (!document.hidden) refresh();
}, REFRESH_MS);
refresh();

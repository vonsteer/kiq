import { createHash } from 'node:crypto';
import { createServer, type IncomingMessage, type RequestListener, type Server } from 'node:http';
import { SQSClient } from '@aws-sdk/client-sqs';
import { createKiq, type Kiq, memoryBackend } from '@vonsteer/kiq';
import { createDashboard, type DashboardOptions } from '@vonsteer/kiq/dashboard';
import { sqsBackend } from '@vonsteer/kiq/sqs';
import { afterEach, describe, expect, it, vi } from 'vitest';

const servers: Server[] = [];
const FROM_PAGE = { 'X-Kiq-Dashboard': '1', 'Sec-Fetch-Site': 'same-origin' };

afterEach(async () => {
  for (const server of servers.splice(0)) {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});

async function serve(listener: RequestListener): Promise<string> {
  const server = createServer(listener);
  servers.push(server);
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('no port');
  return `http://127.0.0.1:${address.port}`;
}

const silent = () => ({ debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() });

async function start(options: Partial<DashboardOptions> = {}) {
  const kiq = options.kiq ?? createKiq({ backend: memoryBackend() });
  const logger = silent();
  const url = await serve(
    createDashboard({ kiq, queues: ['mail', 'reports'], authorize: () => true, logger, ...options }),
  );
  const get = (path: string) => fetch(`${url}${path}`, { redirect: 'manual' });
  const post = (path: string, headers: Record<string, string> = FROM_PAGE) =>
    fetch(`${url}${path}`, { method: 'POST', headers });
  return { kiq, logger, url, get, post };
}

/** Leaves one completed and one failed job in `mail`. */
async function runJobs(kiq: Kiq): Promise<void> {
  kiq.task('welcome', { queue: 'mail' }, async (_: { to: string }, ctx) => {
    await ctx.updateProgress('secret progress');
    return 'secret result';
  });
  kiq.task('invoice', { queue: 'mail' }, async () => {
    throw new Error('no printer');
  });
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  const meta = { trace: 'secret meta' };
  const data = { to: 'secret data' };
  const sent = await kiq.add({ queue: 'mail', name: 'welcome', data, meta, opts: { jobId: 'done' } });
  const broken = await kiq.add({ queue: 'mail', name: 'invoice', data, meta, opts: { jobId: 'broken' } });
  await sent.result({ pollMs: 5 });
  await expect(broken.result({ pollMs: 5 })).rejects.toThrow('no printer');
  await worker.close();
}

const addDelayed = (kiq: Kiq, jobId: string) =>
  kiq.add({ queue: 'mail', name: 'later', data: 1, opts: { jobId, delay: 60_000, attempts: 3 } });

describe('access', () => {
  it.each(['/', '/api/queues', '/nothing'])('refuses %s without permission', async (path) => {
    const { get } = await start({ authorize: () => false });
    const response = await get(path);
    expect(response.status).toBe(401);
    expect(await response.json()).toEqual({ error: 'unauthorized' });
  });

  it('refuses actions without permission', async () => {
    const { kiq, post } = await start({ authorize: async () => false, allowActions: true });
    expect((await post('/api/pause?queue=mail')).status).toBe(401);
    expect(await kiq.pausedQueues()).toEqual([]);
  });

  it('refuses when authorize throws, and tells only the logger', async () => {
    const error = new Error('session store at 10.0.0.1 is down');
    const { get, logger } = await start({ authorize: () => Promise.reject(error) });
    const response = await get('/api/queues');
    expect(response.status).toBe(401);
    expect(await response.text()).not.toContain('session store');
    expect(logger.error).toHaveBeenCalledWith('kiq dashboard authorize error', error);
  });

  it('refuses an answer that is not exactly true', async () => {
    const authorize = vi.fn().mockReturnValue('yes');
    expect((await (await start({ authorize })).get('/')).status).toBe(401);
  });

  it('passes the request to authorize', async () => {
    const authorize = (req: IncomingMessage) => req.headers.cookie === 'session=ada';
    const { url } = await start({ authorize });
    expect((await fetch(url)).status).toBe(401);
    expect((await fetch(url, { headers: { cookie: 'session=ada' } })).status).toBe(200);
  });
});

describe('page', () => {
  it('runs only its own script and style', async () => {
    const { get } = await start();
    const response = await get('/');
    const html = await response.text();
    const policy = response.headers.get('content-security-policy');
    for (const tag of ['script', 'style']) {
      const source = html.split(new RegExp(`<${tag}[^>]*>`))[1]?.split(`</${tag}>`)[0] ?? '';
      expect(source.length).toBeGreaterThan(100);
      const hash = createHash('sha256').update(source).digest('base64');
      expect(policy).toContain(`${tag}-src 'sha256-${hash}'`);
    }
    expect(policy).toContain("default-src 'none'");
    expect(policy).toContain("frame-ancestors 'none'");
    expect(policy).not.toContain('unsafe-inline');
    expect(response.headers.get('content-type')).toBe('text/html; charset=utf-8');
  });

  it.each(['/', '/api/queues', '/nothing'])('sends the security headers with %s', async (path) => {
    const { headers } = await (await start()).get(path);
    expect(headers.get('content-security-policy')).toContain("frame-ancestors 'none'");
    expect(headers.get('x-content-type-options')).toBe('nosniff');
    expect(headers.get('cache-control')).toBe('no-store');
    expect(headers.get('referrer-policy')).toBe('no-referrer');
  });

  it('answers 404 to unknown paths and 405 to other methods', async () => {
    const { get, post } = await start({ allowActions: true });
    expect((await get('/nothing')).status).toBe(404);
    expect((await post('/')).status).toBe(405);
    expect((await post('/api/queues')).headers.get('allow')).toBe('GET');
    expect((await get('/api/pause?queue=mail')).headers.get('allow')).toBe('POST');
  });
});

describe('mounting', () => {
  it.each(['/admin/queues', 'admin/queues/'])('serves below the basePath %s', async (basePath) => {
    const { get } = await start({ basePath });
    expect((await get('/admin/queues/')).status).toBe(200);
    expect((await get('/admin/queues/api/queues')).status).toBe(200);
    expect((await get('/admin/queues?tab=1')).headers.get('location')).toBe('./queues/?tab=1');
    for (const path of ['/', '/api/queues', '/admin/queues-old/']) expect((await get(path)).status).toBe(404);
  });

  it('accepts / as the basePath', async () => {
    const { get } = await start({ basePath: '/' });
    expect((await get('/')).status).toBe(200);
    expect((await get('/api/queues')).status).toBe(200);
  });

  it.each([undefined, '/queues'])('works behind a router, with basePath %s', async (basePath) => {
    const kiq = createKiq({ backend: memoryBackend() });
    const dashboard = createDashboard({
      kiq,
      queues: ['mail'],
      authorize: () => true,
      ...(basePath && { basePath }),
    });
    const url = await serve((req, res) => {
      const originalUrl = String(req.url);
      const rest = originalUrl.replace('/queues', '');
      Object.assign(req, { originalUrl, url: rest.startsWith('/') ? rest : `/${rest}` });
      void dashboard(req, res);
    });
    const redirect = await fetch(`${url}/queues?tab=1`, { redirect: 'manual' });
    expect(redirect.status).toBe(302);
    expect(redirect.headers.get('location')).toBe('./queues/?tab=1');
    const followed = await fetch(`${url}/queues?tab=1`);
    expect(followed.url).toBe(`${url}/queues/?tab=1`);
    expect(followed.headers.get('content-type')).toContain('text/html');
    expect((await fetch(`${url}/queues/api/jobs?queue=mail&state=failed`)).status).toBe(200);
  });
});

describe('reading', () => {
  it('lists the queues with their counts', async () => {
    const { kiq, get } = await start();
    await addDelayed(kiq, 'a');
    await kiq.pause({ queue: 'reports' });
    const none = { waiting: 0, delayed: 0, active: 0, completed: 0, failed: 0 };
    expect(await (await get('/api/queues')).json()).toEqual({
      allowActions: false,
      queues: [
        { name: 'mail', counts: { ...none, delayed: 1 }, paused: false },
        { name: 'reports', counts: none, paused: true },
      ],
    });
  });

  it('hides payloads, progress, results and meta by default', async () => {
    const { kiq, get } = await start();
    await runJobs(kiq);
    const paths = [
      'jobs?queue=mail&state=completed',
      'jobs?queue=mail&state=failed',
      'job?queue=mail&id=done',
    ];
    for (const path of paths) expect(await (await get(`/api/${path}`)).text()).not.toContain('secret');
    const time = expect.any(Number);
    const jobs = [
      {
        id: 'broken',
        name: 'invoice',
        state: 'failed',
        attemptsMade: 1,
        attempts: 1,
        createdAt: time,
        runAt: time,
        startedAt: time,
        finishedAt: time,
        error: 'no printer',
      },
    ];
    expect(await (await get('/api/jobs?queue=mail&state=failed')).json()).toEqual({ jobs });
  });

  it('shows them in the job detail with showData', async () => {
    const { kiq, get } = await start({ showData: true });
    await runJobs(kiq);
    const data = { to: 'secret data' };
    const meta = { trace: 'secret meta' };
    const done = { data, meta, progress: 'secret progress', result: 'secret result' };
    expect(await (await get('/api/job?queue=mail&id=done')).json()).toMatchObject({ job: done });
    const broken = await (await get('/api/job?queue=mail&id=broken')).json();
    expect(broken).toMatchObject({ job: { data, meta, error: 'no printer' } });
    expect(broken).not.toHaveProperty('job.result');
    expect(await (await get('/api/jobs?queue=mail&state=completed')).text()).not.toContain('secret');
  });

  it('shows one attempt for a job that was stored without the option', async () => {
    const backend = memoryBackend();
    const { get } = await start({ kiq: createKiq({ backend }) });
    const job = { id: 'a', queue: 'mail', name: 'old', data: 1, meta: {}, opts: {}, runAt: 0, createdAt: 0 };
    await backend.add(job);
    const list = await (await get('/api/jobs?queue=mail&state=waiting')).json();
    expect(list).toMatchObject({ jobs: [{ attemptsMade: 0, attempts: 1 }] });
  });

  it('limits the list', async () => {
    const { kiq, get } = await start();
    for (const id of ['a', 'b', 'c']) await addDelayed(kiq, id);
    const list = await (await get('/api/jobs?queue=mail&state=delayed&limit=2')).json();
    expect(list).toMatchObject({ jobs: [{ id: 'a', attempts: 3 }, { id: 'b' }] });
  });

  it.each([
    ['jobs?queue=other&state=failed', 404, 'unknown queue'],
    ['jobs?state=failed', 404, 'unknown queue'],
    ['jobs?queue=mail&state=constructor', 400, 'invalid state'],
    ['jobs?queue=mail', 400, 'invalid state'],
    ['jobs?queue=mail&state=failed&limit=201', 400, 'invalid limit'],
    ['jobs?queue=mail&state=failed&limit=0', 400, 'invalid limit'],
    ['jobs?queue=mail&state=failed&limit=1.5', 400, 'invalid limit'],
    ['job?queue=other&id=a', 404, 'unknown queue'],
    ['job?queue=mail', 400, 'invalid id'],
    [`job?queue=mail&id=${'a'.repeat(1_001)}`, 400, 'invalid id'],
    ['job?queue=mail&id=gone', 404, 'unknown job'],
  ])('refuses %s', async (path, status, error) => {
    const { kiq, get } = await start();
    await kiq.add({ queue: 'other', name: 'private', data: 1, opts: { jobId: 'a' } });
    const response = await get(`/api/${path}`);
    expect(response.status).toBe(status);
    expect(await response.json()).toEqual({ error });
  });

  it('keeps working next to a queue that is not tracked', async () => {
    const client = new SQSClient({ region: 'eu-west-1' });
    const delaysUrl = 'https://sqs.example.com/delays';
    const kiq = createKiq({ backend: sqsBackend({ client, jobsUrl: () => delaysUrl, delaysUrl }) });
    const { get, logger } = await start({ kiq });
    const queues = ['mail', 'reports'].map((name) => ({ name, counts: null, paused: false }));
    expect(await (await get('/api/queues')).json()).toEqual({ allowActions: false, queues });
    const response = await get('/api/jobs?queue=mail&state=waiting');
    expect(response.status).toBe(409);
    expect(await response.text()).toContain('without tracking');
    expect(logger.error).not.toHaveBeenCalled();
  });

  it.each(['queues', 'jobs?queue=mail&state=failed'])('hides why %s failed', async (path) => {
    const error = new Error('connect ECONNREFUSED 10.0.0.1');
    const fail = () => Promise.reject(error);
    const kiq = createKiq({ backend: { ...memoryBackend(), counts: fail, list: fail } });
    const log = vi.spyOn(console, 'error').mockReturnValue();
    const dashboard = createDashboard({ kiq, queues: ['mail'], authorize: () => true });
    const response = await fetch(`${await serve(dashboard)}/api/${path}`);
    expect(response.status).toBe(500);
    expect(await response.json()).toEqual({ error: 'internal error' });
    expect(log).toHaveBeenCalledWith('kiq dashboard error', error);
    log.mockRestore();
  });
});

describe('actions', () => {
  it.each(['pause?queue=mail', 'resume?queue=mail', 'run?queue=mail&id=a', 'cancel?queue=mail&id=a'])(
    'refuses %s by default',
    async (path) => {
      const { kiq, post } = await start();
      const job = await addDelayed(kiq, 'a');
      const response = await post(`/api/${path}`);
      expect(response.status).toBe(403);
      expect(await job.state()).toBe('delayed');
      expect(await kiq.pausedQueues()).toEqual([]);
    },
  );

  it.each([
    ['no headers', {}],
    ['no origin', { 'X-Kiq-Dashboard': '1' }],
    ['no custom header', { 'Sec-Fetch-Site': 'same-origin' }],
    ['another site', { 'X-Kiq-Dashboard': '1', 'Sec-Fetch-Site': 'cross-site' }],
    ['another subdomain', { 'X-Kiq-Dashboard': '1', 'Sec-Fetch-Site': 'same-site' }],
    ['another origin', { 'X-Kiq-Dashboard': '1', Origin: 'https://evil.example' }],
    ['a hidden origin', { 'X-Kiq-Dashboard': '1', Origin: 'null' }],
  ])('refuses a request with %s', async (_, headers) => {
    const { kiq, post } = await start({ allowActions: true });
    expect((await post('/api/pause?queue=mail', headers)).status).toBe(403);
    expect(await kiq.pausedQueues()).toEqual([]);
  });

  it('pauses and resumes a queue', async () => {
    const { kiq, post, url } = await start({ allowActions: true });
    const byOrigin = { 'X-Kiq-Dashboard': '1', Origin: url };
    expect(await (await post('/api/pause?queue=mail', byOrigin)).json()).toEqual({ done: true });
    expect(await kiq.pausedQueues()).toEqual(['mail']);
    const behindTls = { ...byOrigin, Origin: url.replace('http:', 'https:') };
    expect((await post('/api/resume?queue=mail', behindTls)).status).toBe(200);
    expect(await kiq.pausedQueues()).toEqual([]);
  });

  it('runs a job now, retries a failed one and cancels', async () => {
    const { kiq, post } = await start({ allowActions: true });
    await runJobs(kiq);
    const early = await addDelayed(kiq, 'early');
    const unwanted = await addDelayed(kiq, 'unwanted');
    expect(await (await post('/api/run?queue=mail&id=early')).json()).toEqual({ done: true });
    expect(await early.state()).toBe('waiting');
    expect(await (await post('/api/run?queue=mail&id=broken')).json()).toEqual({ done: true });
    expect(await kiq.handle({ queue: 'mail', id: 'broken' }).state()).toBe('waiting');
    expect(await (await post('/api/cancel?queue=mail&id=unwanted')).json()).toEqual({ done: true });
    expect(await unwanted.state()).toBeNull();
    expect(await (await post('/api/cancel?queue=mail&id=done')).json()).toEqual({ done: false });
  });

  it('refuses queues that it does not show', async () => {
    const { kiq, post } = await start({ allowActions: true });
    expect((await post('/api/pause?queue=other')).status).toBe(404);
    expect((await post('/api/run?queue=other&id=a')).status).toBe(404);
    expect(await kiq.pausedQueues()).toEqual([]);
  });
});

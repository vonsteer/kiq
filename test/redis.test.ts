import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { Redis } from 'ioredis';
import { afterAll, expect, it } from 'vitest';
import { redisBackend } from '../src/backends/redis/index.js';
import { AFTER_CHILDREN, refKey } from '../src/children.js';
import { createKiq } from '../src/kiq.js';
import { claimJobs, newJob, runConformance } from './conformance.js';
import { redisUrl } from './env.js';

const prefix = `test-${randomUUID()}`;
const client = new Redis(redisUrl);
const backend = redisBackend({ client, prefix });

afterAll(async () => {
  const keys = await client.keys(`${prefix}:*`);
  if (keys.length > 0) await client.unlink(...keys);
  await client.quit();
});

it('removes at most 1,000 surplus jobs when one finishes', async () => {
  const queue = randomUUID();
  await Promise.all(Array.from({ length: 1_010 }, () => backend.add(newJob({ queue }))));
  const leases = await claimJobs({ backend, queue, count: 1_010 });
  await Promise.all(leases.map((lease) => backend.complete({ lease, result: null })));
  for (const completed of [11, 1]) {
    await backend.add(newJob({ queue, opts: { keepCompletedCount: 1 } }));
    const [lease] = await claimJobs({ backend, queue, count: 1 });
    if (lease) await backend.complete({ lease, result: null });
    expect(await backend.counts({ queue })).toMatchObject({ completed });
  }
});

runConformance({
  name: 'redis',
  makeBackend: async () => ({
    backend,
    otherProcess: redisBackend({ client, prefix }),
    corrupt: async ({ queue, id }) => {
      await client.hset(`${prefix}:{${queue}}:job:${id}`, 'job', JSON.stringify({ id, queue, opts: 'nope' }));
    },
  }),
});

it('frees the deduplication id of a job whose data is gone', async () => {
  const queue = randomUUID();
  const opts = { deduplication: { id: 'x' } };
  await backend.add(newJob({ queue, id: 'gone', opts }));
  await client.del(`${prefix}:{${queue}}:job:gone`);
  expect(await backend.add(newJob({ queue, id: 'next', opts }))).toEqual({ id: 'next', created: true });
});

it('lets the results of children expire with their parent, and deletes them with it', async () => {
  const queue = randomUUID();
  const child = { queue, id: 'child', name: 'step' };
  const parent = { ...newJob({ queue, id: 'p' }), runAt: AFTER_CHILDREN, children: [child] };
  const [jobKey, childrenKey] = ['job', 'children'].map((kind) => `${prefix}:{${queue}}:${kind}:p`);
  if (!jobKey || !childrenKey) throw new Error('no keys');
  await backend.add(parent);
  const job = await backend.get(parent);
  if (!job || !backend.children) throw new Error('nothing was added');
  await backend.children.failParent({ parent: job, child: refKey(child), error: 'x' });
  const difference = (await client.pttl(childrenKey)) - (await client.pttl(jobKey));
  expect(Math.abs(difference)).toBeLessThan(1_000);
  expect(await client.pttl(childrenKey)).toBeGreaterThan(0);
  await backend.children.record({ parent, child: refKey(child), result: 1 });
  await backend.runNow({ ...parent, afterChildren: true });
  expect(await client.pttl(childrenKey)).toBe(-1);
  await backend.remove(parent);
  expect(await client.exists(childrenKey)).toBe(0);
});

it('completes 1,000 jobs exactly once with 5 workers', async () => {
  const queue = 'workers';
  const runs = new Map<number, number>();
  const clients = Array.from({ length: 5 }, () => new Redis(redisUrl));
  const kiqs = clients.map((own) =>
    createKiq({
      backend: redisBackend({ client: own, prefix }),
      idleWait: { minMs: 10, maxMs: 50 },
    }),
  );
  const tasks = kiqs.map((kiq) =>
    kiq.task('count', { queue }, async (n: number) => void runs.set(n, (runs.get(n) ?? 0) + 1)),
  );
  const workers = kiqs.map((kiq) => kiq.worker({ concurrency: 10 }));
  await Promise.all(workers.map((worker) => worker.start()));
  await Promise.all(Array.from({ length: 1_000 }, (_, n) => tasks[n % 5]?.kiq(n)));

  await expect
    .poll(() => backend.counts({ queue }), { timeout: 30_000 })
    .toEqual({ waiting: 0, delayed: 0, active: 0, completed: 1_000, failed: 0 });
  await Promise.all(workers.map((worker) => worker.close()));
  await Promise.all(clients.map((own) => own.quit()));
  expect(runs.size).toBe(1_000);
  expect([...runs.values()].every((count) => count === 1)).toBe(true);
});

it('claims every due job when more are due than one claim promotes', async () => {
  const queue = 'backlog';
  const runAt = Date.now() + 1_000;
  const jobs = Array.from({ length: 1_200 }, () => ({ ...newJob({ queue }), runAt }));
  await Promise.all(jobs.map((job) => backend.add(job)));
  const leases = await claimJobs({ backend, queue, count: jobs.length });
  expect(new Set(leases.map((lease) => lease.job.id)).size).toBe(jobs.length);
});

it('does not list a job that was added again under its earlier outcome', async () => {
  const job = newJob({ queue: 'again', id: 'same', opts: { keepCompletedMs: 300 } });
  await backend.add(job);
  const [lease] = await claimJobs({ backend, queue: job.queue, count: 1 });
  if (!lease) throw new Error('nothing was claimed');
  await backend.complete({ lease, result: 1 });
  await expect.poll(() => backend.add(job), { interval: 20 }).toMatchObject({ created: true });
  expect(await backend.list({ queue: job.queue, state: 'completed', limit: 9 })).toEqual([]);
  expect(await backend.list({ queue: job.queue, state: 'waiting', limit: 9 })).toMatchObject([
    { id: 'same' },
  ]);
  expect(await backend.counts({ queue: job.queue })).toMatchObject({ waiting: 1, completed: 0 });
});

it('takes over a stalled job in claim order, before younger waiting jobs', async () => {
  const queue = 'stalled';
  await backend.add(newJob({ queue, id: 'old', opts: { priority: 1 } }));
  await claimJobs({ backend, queue, count: 1, leaseMs: 1 });
  await sleep(10);
  await backend.add(newJob({ queue, id: 'young', opts: { priority: 1 } }));
  await backend.add(newJob({ queue, id: 'urgent' }));
  const leases = await claimJobs({ backend, queue, count: 3 });
  expect(leases.map(({ job, stalled }) => [job.id, stalled])).toEqual([
    ['urgent', false],
    ['old', true],
    ['young', false],
  ]);
});

it('skips a job whose hash is gone', async () => {
  const queue = 'evicted';
  const jobs = [newJob({ queue, id: 'gone' }), newJob({ queue, id: 'here' })];
  for (const job of jobs) await backend.add(job);
  await client.del(`${prefix}:{${queue}}:job:gone`);
  const leases = await claimJobs({ backend, queue, count: 1 });
  expect(leases[0]?.job.id).toBe('here');
  expect(await backend.counts({ queue })).toMatchObject({ waiting: 0, active: 1 });
});

it('works after the server forgot the scripts', async () => {
  await client.script('FLUSH');
  expect(await backend.add(newJob({ queue: 'flushed' }))).toMatchObject({ created: true });
});

it('rejects when a key holds something kiq did not write', async () => {
  const limit = { key: 'taken', max: 1, windowMs: 1_000 };
  await backend.rateLimit(limit);
  const [key] = await client.keys(`${prefix}:*taken*`);
  if (!key) throw new Error('no key');
  await client.set(key, 'text');
  await expect(backend.rateLimit(limit)).rejects.toThrow('not an integer');
});

const never = new AbortController().signal;

async function subscribersOf(queue: string): Promise<number> {
  const [, count] = await client.pubsub('NUMSUB', `${prefix}:{${queue}}:wake`);
  return Number(count);
}

it('subscribes while a worker waits, on one connection for every queue', async () => {
  const [first, second] = [backend.watch({ queue: 'sub-a' }), backend.watch({ queue: 'sub-b' })];
  await Promise.all([first, second].map((watcher) => watcher.wait({ max: 1, ms: 5_000, signal: never })));
  await first.close();
  expect(await subscribersOf('sub-b')).toBe(1);
  await second.close();
  await expect.poll(() => subscribersOf('sub-b')).toBe(0);
});

it('polls without a second connection when wakeUp is false', async () => {
  const quiet = redisBackend({ client, prefix, wakeUp: false });
  const watcher = quiet.watch({ queue: 'quiet' });
  const woken = watcher.wait({ max: 1, ms: 100, signal: never });
  await quiet.add(newJob({ queue: 'quiet' }));
  expect(await subscribersOf('quiet')).toBe(0);
  expect(await woken).toBe(false);
  await watcher.close();
});

it('subscribes again after the connection dropped', async () => {
  const queue = 'dropped';
  const watcher = backend.watch({ queue });
  await watcher.wait({ max: 1, ms: 5_000, signal: never });
  await client.call('CLIENT', 'KILL', 'TYPE', 'pubsub');
  await expect.poll(() => subscribersOf(queue)).toBe(1);
  const woken = watcher.wait({ max: 1, ms: 5_000, signal: never });
  await backend.add(newJob({ queue }));
  expect(await woken).toBe(true);
  await watcher.close();
});

it('adds jobs and reports the error for a user without access to channels', async () => {
  const username = `user-${randomUUID()}`;
  await client.acl('SETUSER', username, 'on', '>secret', '~*', '+@all', 'resetchannels');
  const own = new Redis(redisUrl, { username, password: 'secret' });
  const limited = redisBackend({ client: own, prefix });
  const watcher = limited.watch({ queue: 'acl' });
  const wait = () => watcher.wait({ max: 1, ms: 5_000, signal: never });
  await expect(wait()).rejects.toThrow('NOPERM');
  await expect(wait()).rejects.toThrow('NOPERM');
  expect(await limited.add(newJob({ queue: 'acl' }))).toMatchObject({ created: true });
  await watcher.close();
  await own.quit();
  await client.acl('DELUSER', username);
});

it('forgets a subscription that is still on its way when the worker closes', async () => {
  const watcher = backend.watch({ queue: 'short' });
  await watcher.wait({ max: 1, ms: 1, signal: AbortSignal.abort() });
  await watcher.close();
  const next = backend.watch({ queue: 'short' });
  expect(await next.wait({ max: 1, ms: 5_000, signal: never })).toBe(true);
  await next.close();
});

it('keeps polling while the server can not be reached', async () => {
  const away = new Redis({ host: '127.0.0.1', port: 1, lazyConnect: true });
  const watcher = redisBackend({ client: away, prefix }).watch({ queue: 'q' });
  expect(await watcher.wait({ max: 1, ms: 200, signal: never })).toBe(false);
  await watcher.close();
});

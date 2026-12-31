import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { memoryBackend } from '../src/backends/memory.js';
import type { MemoryEntry } from '../src/backends/memory-entry.js';
import { refKey } from '../src/children.js';
import type { ChildResult } from '../src/flows.js';
import type { Kiq } from '../src/kiq.js';
import type { Ctx } from '../src/task.js';
import type { Backend } from '../src/types.js';
import { advance, testKiq } from './helpers.js';

beforeEach(() => void vi.useFakeTimers({ now: 1_700_000_000_000 }));
afterEach(() => void vi.useRealTimers());

const steps = { queue: 'steps', name: 'step' };
const report = { queue: 'reports', name: 'report' };

/** Runs every job. A job fails while its id is in `broken`, and else returns its children's results or its data. */
function runAll(kiq: Kiq, broken: Set<string> = new Set()): { ran: string[]; stop(): Promise<void> } {
  const ran: string[] = [];
  const worker = kiq.worker({
    concurrency: 5,
    leaseMs: 1_000,
    queues: ['steps', 'reports'],
    handler: async (data, { job, childResults }) => {
      ran.push(job.id);
      if (broken.has(job.id)) throw new Error('boom');
      return job.children ? (await childResults()).map(({ id, result }) => [id, result]) : data;
    },
  });
  void worker.start();
  return { ran, stop: () => worker.close() };
}

const child = (jobId: string, data: unknown = jobId) => ({ task: steps, data, opts: { jobId } });
const twoSteps = { task: report, data: null, opts: { jobId: 'r' }, children: [child('a'), child('b')] };

/** A flow of three levels: `top` waits for `r`, which waits for `a` and `b`. */
const threeLevels = { task: report, data: null, opts: { jobId: 'top' }, children: [twoSteps] };

it('runs a parent after its children, with their results in the order given', async () => {
  const objects = new Map<string, string>();
  const payloadStore = {
    thresholdBytes: 100,
    put: async ({ key, body }: { key: string; body: string }) => void objects.set(key, body),
    get: async ({ key }: { key: string }) => objects.get(key) ?? '',
  };
  const kiq = testKiq({ payloadStore });
  const step = kiq.task('step', { queue: 'steps', attempts: 2 }, async (text: string, ctx) => {
    if (ctx.attempt === 1) throw new Error('try again');
    return text.repeat(200);
  });
  const seen: ChildResult[][] = [];
  const total = kiq.task('report', { queue: 'reports' }, async (_: { title: string }, ctx: Ctx) => {
    seen.push(await ctx.childResults());
    return seen.length;
  });
  const flow = await kiq.flow({
    task: total,
    data: { title: 'week' },
    children: [
      { task: step, data: 'x', opts: { jobId: 'late', delay: 500 } },
      { task: steps, data: 'y', opts: { jobId: 'early', attempts: 2 } },
    ],
  });
  expect(flow.children.map(({ id }) => id)).toEqual(['late', 'early']);
  expect(await flow.state()).toBe('delayed');
  expect(await flow.runNow()).toBe(false);
  expect(await flow.children[0]?.state()).toBe('delayed');

  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(300);
  const early = { ...steps, id: 'early', result: 'y'.repeat(200) };
  expect(await kiq.childResults(flow)).toEqual([early]);
  expect(seen).toEqual([]);
  await advance(1_000);
  const count: number = await flow.result();
  expect(count).toBe(1);
  expect(seen).toEqual([[{ ...steps, id: 'late', result: 'x'.repeat(200) }, early]]);
  expect(await kiq.childResults({ queue: 'reports', id: 'missing' })).toEqual([]);
  await worker.close();
});

it('runs a flow of several levels from the bottom up', async () => {
  const kiq = testKiq();
  const top = await kiq.flow({ ...threeLevels, children: [twoSteps, child('c')] });
  const { ran, stop } = runAll(kiq);
  await advance(200);
  expect(ran.toSorted()).toEqual(['a', 'b', 'c', 'r', 'top']);
  expect(ran.slice(-2)).toEqual(['r', 'top']);
  const steps = [
    ['a', 'a'],
    ['b', 'b'],
  ];
  expect(await top.result()).toEqual([
    ['r', steps],
    ['c', 'c'],
  ]);
  expect(top.children[0]?.children.map(({ id }) => id)).toEqual(['a', 'b']);
  await stop();
});

it('gives a job without children no results, and treats an empty list as none', async () => {
  const kiq = testKiq();
  const flow = await kiq.flow({ task: steps, data: 1, children: [] });
  expect(await flow.state()).toBe('waiting');
  expect(await kiq.childResults(flow)).toEqual([]);
});

it('fails every job above a child that fails for good, and tells listeners', async () => {
  const kiq = testKiq({ events: true });
  const events = kiq.events({ queue: 'reports' });
  const heard: string[] = [];
  events.on('failed', ({ id, error }) => heard.push(`${id}: ${error}`));
  await events.ready();
  const top = await kiq.flow(threeLevels);
  const { ran, stop } = runAll(kiq, new Set(['a']));
  await advance(200);
  const error = 'child a of queue steps failed: boom';
  expect(heard).toEqual([`r: ${error}`, `top: child r of queue reports failed: ${error}`]);
  await expect(top.result()).rejects.toThrow(`child r of queue reports failed: ${error}`);
  expect(ran.toSorted()).toEqual(['a', 'b']);
  await stop();
});

it('runs the parents after all when the failed child runs again and completes', async () => {
  const kiq = testKiq();
  const top = await kiq.flow(threeLevels);
  const broken = new Set(['a']);
  const { ran, stop } = runAll(kiq, broken);
  await advance(200);
  expect(await top.state()).toBe('failed');
  expect(await top.runNow()).toBe(false);
  expect(await kiq.handle({ queue: 'steps', id: 'a' }).runNow()).toBe(true);
  await advance(200);
  expect(await top.state()).toBe('failed');
  broken.clear();
  await kiq.handle({ queue: 'steps', id: 'a' }).runNow();
  await advance(200);
  expect(await top.state()).toBe('completed');
  expect(ran.slice(-3)).toEqual(['a', 'r', 'top']);
  await stop();
});

it('fails the parents of a child that is cancelled, and keeps the children of a parent that is', async () => {
  const kiq = testKiq();
  const top = await kiq.flow(threeLevels);
  expect(await kiq.handle({ queue: 'steps', id: 'a' }).cancel()).toBe(true);
  await expect(top.result()).rejects.toThrow(
    'child r of queue reports failed: child a of queue steps was removed',
  );

  const other = await kiq.flow({ task: report, data: null, children: [child('c')] });
  expect(await other.cancel()).toBe(true);
  const { ran, stop } = runAll(kiq);
  await advance(100);
  expect(ran.toSorted()).toEqual(['b', 'c']);
  expect(await other.children[0]?.cancel()).toBe(false);
  await stop();
});

it('cancels a job with a corrupt record, but not when the backend is down', async () => {
  const entries = new Map<string, MemoryEntry>();
  const backend = memoryBackend({ entries });
  const job = await testKiq({ backend }).add({ ...steps, data: 1 });
  const entry = entries.get(refKey(job));
  if (entry) Object.assign(entry.job, { opts: 'nope' });
  const get = (): Promise<never> => Promise.reject(new Error('down'));
  await expect(
    testKiq({ backend: { ...backend, get } })
      .handle(job)
      .cancel(),
  ).rejects.toThrow('down');
  expect(await job.cancel()).toBe(true);
});

it('repeats a child whose worker died before it completed, and runs the parent once', async () => {
  const backend = memoryBackend();
  let crashes = 1;
  const complete: Backend['complete'] = async (args) => {
    if (args.lease.job.id === 'a' && crashes-- > 0) throw new Error('died');
    return backend.complete(args);
  };
  const kiq = testKiq({ backend: { ...backend, complete }, logger: { ...console, error: vi.fn() } });
  const flow = await kiq.flow({
    ...twoSteps,
    children: [{ ...child('a'), opts: { jobId: 'a', attempts: 2 } }, child('b')],
  });
  const { ran, stop } = runAll(kiq);
  await advance(100);
  expect(await flow.state()).toBe('completed');
  expect(await flow.children[0]?.state()).toBe('active');
  await advance(2_000);
  expect(ran).toEqual(['a', 'b', 'r', 'a']);
  expect(await flow.children[0]?.state()).toBe('completed');
  expect(await flow.state()).toBe('completed');
  await stop();
});

it('still runs the parent when the worker of the last child died and the child then fails', async () => {
  const backend = memoryBackend();
  const kiq = testKiq({ backend });
  const flow = await kiq.flow({ ...twoSteps, children: [child('a')] });
  await backend.claim({ queue: 'steps', max: 1, leaseMs: 10 });
  await backend.children?.record({
    parent: flow,
    child: refKey({ queue: 'steps', id: 'a' }),
    result: 'kept',
  });
  await advance(20);
  const { ran, stop } = runAll(kiq);
  await advance(100);
  expect(ran).toEqual(['r']);
  expect(await flow.children[0]?.state()).toBe('failed');
  expect(await flow.result()).toEqual([['a', 'kept']]);
  await stop();
});

it('fails the parent when its child stalls too often or has no task', async () => {
  const backend = memoryBackend();
  const kiq = testKiq({ backend });
  const stalls = kiq.task('stalls', { queue: 'steps' }, async () => {});
  const stalled = await kiq.flow({ task: report, data: 1, children: [{ task: stalls, data: undefined }] });
  await backend.claim({ queue: 'steps', max: 1, leaseMs: 10 });
  const unknown = await kiq.flow({ task: report, data: 1, children: [child('a')] });
  await advance(20);
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(100);
  await expect(stalled.result()).rejects.toThrow('failed: stalled');
  await expect(unknown.result()).rejects.toThrow('child a of queue steps failed: no task named step');
  await worker.close();
});

it('finishes a flow whose producer died, without repeating what is done', async () => {
  const backend = memoryBackend();
  const dying = {
    ...backend,
    add: async (job: Parameters<Backend['add']>[0]) =>
      job.id === 'b' ? new Promise<never>(() => {}) : backend.add(job),
  };
  void testKiq({ backend: dying }).flow(threeLevels);
  const kiq = testKiq({ backend });
  const { ran, stop } = runAll(kiq);
  await advance(100);
  expect(ran).toEqual(['a']);
  const top = await kiq.flow(threeLevels);
  expect(top.children[0]?.children.map(({ id }) => id)).toEqual(['b']);
  await advance(100);
  expect(await top.state()).toBe('completed');
  const again = await kiq.flow(threeLevels);
  expect(again.children).toEqual([]);
  await advance(100);
  expect(ran).toEqual(['a', 'b', 'r', 'top']);
  await stop();
});

it('counts a child that an earlier flow with the same ids has finished', async () => {
  const kiq = testKiq();
  const parentOf = (id: string) => ({
    task: report,
    data: null,
    opts: { jobId: `parent of ${id}`, keepCompletedMs: 0, keepFailedMs: 0 },
    children: [child(id)],
  });
  const broken = new Set(['bad']);
  const first = runAll(kiq, broken);
  await kiq.flow(parentOf('good'));
  await kiq.flow(parentOf('bad'));
  await advance(100);
  expect(first.ran.toSorted()).toEqual(['bad', 'good', 'parent of good']);
  await kiq.flow(parentOf('good'));
  await kiq.flow(parentOf('bad'));
  await advance(100);
  expect(first.ran.toSorted()).toEqual(['bad', 'good', 'parent of good', 'parent of good']);
  expect(await kiq.counts({ queue: 'reports' })).toMatchObject({ delayed: 0, failed: 0 });
  await first.stop();
});

it('fails the parents and rejects when a child can not be added', async () => {
  const backend = memoryBackend();
  const kiq = testKiq({ backend });
  await kiq.add({ ...steps, data: 1, opts: { jobId: 'b' } });
  await expect(kiq.flow(threeLevels)).rejects.toThrow(
    'job b of queue steps already exists outside this flow',
  );
  expect(await kiq.get({ queue: 'reports', id: 'top' })).toMatchObject({
    state: 'failed',
    error:
      'child r of queue reports failed: child b of queue steps could not be added: ' +
      'job b of queue steps already exists outside this flow',
  });

  const down = async (): Promise<never> => Promise.reject(new Error('down'));
  const failing = testKiq({
    backend: { ...backend, get: down, add: (job) => (job.id === 'x' ? down() : backend.add(job)) },
  });
  const flow = { task: report, data: null, opts: { jobId: 'p' }, children: [child('x')] };
  await expect(failing.flow(flow)).rejects.toThrow('down');
  expect(await kiq.handle({ queue: 'reports', id: 'p' }).state()).toBe('delayed');
});

it('goes on when a job of the flow disappears in between', async () => {
  const backend = memoryBackend();
  await testKiq({ backend }).flow(twoSteps);
  const kiq = testKiq({ backend: { ...backend, get: async () => null } });
  expect((await kiq.flow(twoSteps)).children).toEqual([]);
  expect(await kiq.handle({ queue: 'steps', id: 'a' }).cancel()).toBe(true);

  const orphans = testKiq({ backend });
  const flow = await orphans.flow({ task: report, data: null, children: [child('c')] });
  await flow.cancel();
  const { stop } = runAll(orphans, new Set(['c']));
  await advance(100);
  expect(await flow.children[0]?.state()).toBe('failed');
  await stop();
});

it('refuses what a flow can not do before it adds anything', async () => {
  const kiq = testKiq();
  const bad = [
    { ...twoSteps, opts: { delay: 5 } },
    { ...twoSteps, children: [{ ...child('a'), opts: { deduplication: { id: 'x' } } }] },
    { ...twoSteps, children: [{ ...child('a'), opts: { keepFailedCount: -1 } }] },
    { ...twoSteps, children: [child('a'), child('a')] },
  ];
  const messages = [
    'delay on a job with children is not supported by kiq',
    'deduplication in a flow is not supported by kiq',
    'keepFailedCount must be 0 or a positive whole number',
    'job r has two children with the same queue and jobId',
  ];
  for (const [index, flow] of bad.entries()) {
    await expect(kiq.flow({ ...threeLevels, children: [flow] })).rejects.toThrow(messages[index]);
  }
  expect(await kiq.counts({ queue: 'reports' })).toMatchObject({ delayed: 0 });

  const { children: _, ...backend } = memoryBackend();
  const without = testKiq({ backend });
  await expect(without.flow(twoSteps)).rejects.toThrow('flows is not supported by the memory backend');
  const job = await without.add({ ...steps, data: 1 });
  expect(await without.childResults(job)).toEqual([]);
  expect(await job.cancel()).toBe(true);
});

import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { memoryBackend } from '../src/backends/memory.js';
import { UnrecoverableError } from '../src/errors.js';
import type { Handler } from '../src/task.js';
import { advance, recordEvents, testKiq } from './helpers.js';

beforeEach(() => void vi.useFakeTimers({ now: 1_700_000_000_000 }));
afterEach(() => void vi.useRealTimers());

const failing: Handler<void, never> = () => {
  throw new Error('boom');
};
const untilAborted: Handler<void, void> = (_, { signal }) =>
  new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason)));

it('never runs more jobs than its concurrency', async () => {
  const kiq = testKiq();
  let running = 0;
  let peak = 0;
  const task = kiq.task('t', async () => {
    running += 1;
    peak = Math.max(peak, running);
    await new Promise((resolve) => setTimeout(resolve, 100));
    running -= 1;
  });
  for (let i = 0; i < 20; i++) await task.kiq();
  const worker = kiq.worker({ concurrency: 5 });
  await worker.start();
  await advance(1_000);
  expect(peak).toBe(5);
  expect(await kiq.counts({ queue: 'default' })).toMatchObject({ completed: 20 });
  await worker.close();
});

it('retries with exponential backoff and fails after the last attempt', async () => {
  const kiq = testKiq();
  const startedAt: number[] = [];
  const task = kiq.task('t', { attempts: 4, backoff: { type: 'exponential', delay: 1_000 } }, () => {
    startedAt.push(Date.now() - 1_700_000_000_000);
    throw new Error('boom');
  });
  const handle = await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  const events = recordEvents(worker);
  await worker.start();
  await advance(10_000);
  expect(startedAt).toEqual([0, 1_000, 3_000, 7_000]);
  expect(events.filter((event) => !event.startsWith('active'))).toEqual([
    'retrying boom',
    'retrying boom',
    'retrying boom',
    'failed boom',
  ]);
  expect(await kiq.get(handle)).toMatchObject({ state: 'failed', error: 'boom', attemptsMade: 4 });
  await worker.close();
});

it('waits the same time between attempts with fixed backoff', async () => {
  const kiq = testKiq();
  const startedAt: number[] = [];
  const task = kiq.task('t', { attempts: 3, backoff: { type: 'fixed', delay: 500 } }, (_: void, ctx) => {
    startedAt.push(Date.now() - 1_700_000_000_000);
    if (ctx.attempt < 3) throw new Error('boom');
    return 'done';
  });
  const handle = await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(2_000);
  expect(startedAt).toEqual([0, 500, 1_000]);
  expect(await handle.result()).toBe('done');
  await worker.close();
});

it('fails at once on UnrecoverableError', async () => {
  const kiq = testKiq();
  const task = kiq.task('t', { attempts: 5 }, () => {
    throw new UnrecoverableError('no point');
  });
  await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  const events = recordEvents(worker);
  await worker.start();
  await advance(100);
  expect(events).toEqual(['active 1', 'failed no point']);
  await worker.close();
});

it('aborts and retries a handler that runs past timeoutMs, even if it ignores the signal', async () => {
  const kiq = testKiq();
  const signals: AbortSignal[] = [];
  const task = kiq.task('t', { attempts: 2, timeoutMs: 1_000 }, (_: void, ctx) => {
    signals.push(ctx.signal);
    return new Promise<void>(() => {});
  });
  await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  const events = recordEvents(worker);
  await worker.start();
  await advance(3_000);
  expect(events).toEqual([
    'active 1',
    'retrying job timed out after 1000 ms',
    'active 2',
    'failed job timed out after 1000 ms',
  ]);
  expect(signals.map((signal) => signal.aborted)).toEqual([true, true]);
  await worker.close();
});

it('aborts and forgets a job whose lease it lost', async () => {
  const backend = memoryBackend();
  const complete = vi.spyOn(backend, 'complete');
  const kiq = testKiq({ backend: { ...backend, complete, extend: async () => false } });
  const task = kiq.task('t', untilAborted);
  await task.kiq();
  const worker = kiq.worker({ concurrency: 1, leaseMs: 2_000 });
  const events = recordEvents(worker);
  await worker.start();
  await advance(1_500);
  expect(events).toEqual(['active 1']);
  expect(complete).not.toHaveBeenCalled();
  await worker.close();
});

it('keeps the lease of a job that runs longer than leaseMs', async () => {
  const kiq = testKiq();
  const task = kiq.task('t', () => new Promise((resolve) => setTimeout(resolve, 5_000, 'slow')));
  await task.kiq();
  const workers = [1, 2].map(() => kiq.worker({ concurrency: 1, leaseMs: 1_000 }));
  const events = workers.map(recordEvents);
  await Promise.all(workers.map((worker) => worker.start()));
  await advance(6_000);
  expect(events.flat()).toEqual(['active 1', 'completed "slow"']);
  await Promise.all(workers.map((worker) => worker.close()));
});

it('waits for running jobs on close and starts no more', async () => {
  const kiq = testKiq();
  const task = kiq.task('t', () => new Promise((resolve) => setTimeout(resolve, 500)));
  await task.kiq();
  await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(100);
  const closed = worker.close();
  await advance(400);
  await closed;
  expect(await kiq.counts({ queue: 'default' })).toMatchObject({ completed: 1, waiting: 1, active: 0 });
});

it('gives back jobs that outlive close, without using an attempt', async () => {
  const kiq = testKiq();
  let runs = 0;
  const task = kiq.task('t', (_: void, ctx) => {
    runs += 1;
    return runs === 1 ? untilAborted(undefined, ctx) : undefined;
  });
  const handle = await task.kiq();
  const first = kiq.worker({ concurrency: 1 });
  await first.start();
  await advance(100);
  const closed = first.close(1_000);
  await advance(1_000);
  await closed;
  expect(await kiq.get(handle)).toMatchObject({ state: 'waiting', attemptsMade: 0 });

  const second = kiq.worker({ concurrency: 1 });
  const events = recordEvents(second);
  await second.start();
  await advance(100);
  expect(events).toEqual(['active 1', 'completed undefined']);
  await second.close();
});

it('fails a stalled job that has no attempts left, without running it', async () => {
  const backend = memoryBackend();
  const kiq = testKiq({ backend });
  const task = kiq.task('t', async () => 'ran');
  await task.kiq();
  await backend.claim({ queue: 'default', max: 1, leaseMs: 100 });
  await advance(200);
  const worker = kiq.worker({ concurrency: 1 });
  const events = recordEvents(worker);
  await worker.start();
  await advance(100);
  expect(events).toEqual(['stalled', 'failed stalled']);
  await worker.close();
});

it('does not count stalls as attempts when maxStalledCount is set', async () => {
  const backend = memoryBackend();
  const kiq = testKiq({ backend });
  const task = kiq.task('t', async (_: void, ctx) => ctx.attempt);
  const stall = async () => {
    await backend.claim({ queue: 'default', max: 1, leaseMs: 100 });
    await advance(200);
  };
  const worker = kiq.worker({ concurrency: 1, maxStalledCount: 1 });
  const events = recordEvents(worker);
  await task.kiq();
  await stall();
  await worker.start();
  await advance(100);
  await worker.close();
  expect(events).toEqual(['stalled', 'active 2', 'completed 1']);

  await task.kiq();
  await stall();
  await stall();
  const next = kiq.worker({ concurrency: 1, maxStalledCount: 1 });
  const nextEvents = recordEvents(next);
  await next.start();
  await advance(100);
  expect(nextEvents).toEqual(['stalled', 'failed job stalled more than allowable limit']);
  await next.close();
});

it('shares a rate limit between workers and does not spend it on empty queues', async () => {
  const kiq = testKiq();
  const startedAt: number[] = [];
  const task = kiq.task('t', { queue: 'banxico' }, () => void startedAt.push(Date.now()));
  kiq.queue('banxico', { rateLimit: { max: 4, durationMs: 15_000 } });
  const workers = [1, 2].map(() => kiq.worker({ concurrency: 5 }));
  await Promise.all(workers.map((worker) => worker.start()));
  await advance(5_000);
  const sentAt = Date.now();
  for (let i = 0; i < 10; i++) await task.kiq();
  await advance(100);
  expect(startedAt).toHaveLength(4);
  await advance(40_000);
  const windows = startedAt.map((at) => Math.floor((at - sentAt) / 15_000));
  expect(windows).toEqual([0, 0, 0, 0, 1, 1, 1, 1, 2, 2]);
  expect(await kiq.jobs({ queue: 'banxico', state: 'completed' })).toHaveLength(10);
  await Promise.all(workers.map((worker) => worker.close()));
});

it('fails a job that has no task', async () => {
  const kiq = testKiq();
  await kiq.add({ queue: 'q', name: 'unknown', data: null });
  const worker = kiq.worker({ queues: ['q'], concurrency: 1 });
  const events = recordEvents(worker);
  await worker.start();
  await advance(100);
  expect(events).toEqual(['failed no task named unknown']);
  await worker.close();
});

it('reports a broken backend and keeps going', async () => {
  const backend = memoryBackend();
  const claim = vi.spyOn(backend, 'claim').mockRejectedValueOnce(new Error('connection lost'));
  const kiq = testKiq({ backend: { ...backend, claim } });
  const task = kiq.task('t', async () => 1);
  await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  const events = recordEvents(worker);
  await worker.start();
  await advance(100);
  expect(events).toEqual(['error connection lost', 'active 1', 'completed 1']);
  await worker.close();
});

it('only fails the job, not the worker, when a handler throws', async () => {
  const kiq = testKiq();
  const bad = kiq.task('bad', failing);
  const good = kiq.task('good', async () => 'ok');
  await bad.kiq();
  const handle = await good.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(100);
  expect(await handle.state()).toBe('completed');
  await worker.close();
});

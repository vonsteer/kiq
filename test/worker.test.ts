import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { memoryBackend } from '../src/backends/memory.js';
import {
  type BackoffDelay,
  backoffDelay as builtInBackoffDelay,
  type FailedAttempt,
} from '../src/backoff.js';
import { UnrecoverableError } from '../src/errors.js';
import type { Handler } from '../src/task.js';
import type { Backend, PayloadStore } from '../src/types.js';
import { newJob } from './conformance.js';
import { advance, recordEvents, testKiq, until } from './helpers.js';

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

it('takes up to the jitter off each delay', async () => {
  const kiq = testKiq();
  const startedAt: number[] = [];
  const backoff = { type: 'fixed', delay: 1_000, jitter: 0.4 } as const;
  const task = kiq.task('t', { attempts: 3, backoff }, () => {
    startedAt.push(Date.now());
    throw new Error('boom');
  });
  vi.spyOn(Math, 'random').mockReturnValueOnce(0.5).mockReturnValueOnce(1);
  await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(3_000);
  const [first = 0, second = 0, third = 0] = startedAt;
  expect([second - first, third - second]).toEqual([800, 600]);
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

it.each([[0], [Number.NaN]])('refuses a concurrency of %d', (concurrency) => {
  expect(() => testKiq().worker({ concurrency })).toThrow(RangeError);
});

it('runs each job once when it is started twice', async () => {
  const kiq = testKiq();
  const task = kiq.task('t', async () => 1);
  await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  const events = recordEvents(worker);
  await worker.start();
  await worker.start();
  await advance(50);
  expect(events).toEqual(['active 1', 'completed 1']);
  await worker.close();
});

it('closes when it was never started', async () => {
  await expect(testKiq().worker({ concurrency: 1 }).close()).resolves.toBeUndefined();
});

it('reports a result the backend could not store', async () => {
  const events = await eventsWith({
    complete: async () => {
      throw new Error('store down');
    },
  });
  expect(events).toEqual(['active 1', 'error store down']);
});

it('keeps a job running when its lease could not be extended once', async () => {
  const backend = memoryBackend();
  vi.spyOn(backend, 'extend').mockRejectedValueOnce(new Error('store down'));
  const kiq = testKiq({ backend });
  const task = kiq.task('t', () => new Promise((resolve) => setTimeout(resolve, 2_500, 'done')));
  await task.kiq();
  const worker = kiq.worker({ concurrency: 1, leaseMs: 3_000 });
  const events = recordEvents(worker);
  await worker.start();
  await advance(3_000);
  expect(events).toEqual(['active 1', 'error store down', 'completed "done"']);
  await worker.close();
});

it.each([
  ['complete', 1, async () => 1],
  ['retry', 2, failing],
  ['fail', 1, failing],
] as const)('reports no outcome when the lease is lost before %s', async (method, attempts, handler) => {
  expect(await eventsWith({ [method]: async () => false }, { attempts, handler })).toEqual(['active 1']);
});

it('gives a claimed job back when it closes during the claim', async () => {
  const memory = memoryBackend();
  const claim: Backend['claim'] = async (args) => {
    await advanceable(100);
    return memory.claim(args);
  };
  const kiq = testKiq({ backend: { ...memory, claim } });
  const handle = await kiq.task('t', async () => 1).kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(50);
  const closed = worker.close();
  await advance(100);
  await closed;
  expect(await kiq.get(handle)).toMatchObject({ state: 'waiting', attemptsMade: 0 });
});

it('closes while it waits for a rate limit', async () => {
  const kiq = testKiq();
  kiq.queue('default', { rateLimit: { max: 1, durationMs: 3_600_000 } });
  const task = kiq.task('t', async () => 1);
  await task.kiq();
  await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(1_000);
  await worker.close();
  expect(await kiq.counts({ queue: 'default' })).toMatchObject({ completed: 1, waiting: 1, active: 0 });
});

it('fails a stalled job even when its payload is gone', async () => {
  const { worker, events } = await stalledWorker(async () => {
    throw new Error('no such key');
  });
  await worker.start();
  await advance(50);
  expect(events).toEqual(['stalled', 'failed stalled']);
  await worker.close();
});

it('gives a job back when it closes before the job starts', async () => {
  const { worker, events, state } = await stalledWorker(async () => {
    await advanceable(100);
    return '"payload"';
  }, 5);
  await worker.start();
  await advance(50);
  const closed = worker.close(0);
  await advance(500);
  await closed;
  expect(events).toEqual(['stalled']);
  expect(await state()).toBe('waiting');
});

it('logs an error that nobody listens to', async () => {
  const backend = memoryBackend();
  const failure = new Error('connection lost');
  vi.spyOn(backend, 'claim').mockRejectedValueOnce(failure);
  const error = vi.fn();
  const kiq = testKiq({ backend, logger: { ...console, error } });
  kiq.task('t', async () => 1);
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(50);
  expect(error.mock.calls.flat()).toContain(failure);
  await worker.close();
});

it('turns a thrown value that is not an error into one', async () => {
  const handler: Handler<void, never> = () => {
    throw 'text';
  };
  expect(await eventsWith({}, { handler })).toEqual(['active 1', 'failed text']);
});

const advanceable = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

async function eventsWith(
  changes: Partial<Backend>,
  { attempts = 1, handler = async () => 1 }: { attempts?: number; handler?: Handler<void, unknown> } = {},
): Promise<string[]> {
  const kiq = testKiq({ backend: { ...memoryBackend(), ...changes } });
  await kiq.task('t', { attempts }, handler).kiq();
  const worker = kiq.worker({ concurrency: 1 });
  const events = recordEvents(worker);
  await worker.start();
  await advance(50);
  const closed = worker.close();
  await advance(0);
  await closed;
  return events;
}

async function stalledWorker(get: PayloadStore['get'], attempts?: number) {
  const backend = memoryBackend();
  const kiq = testKiq({ backend, payloadStore: { thresholdBytes: 1_000, put: async () => {}, get } });
  kiq.task('test', async (data: string) => data);
  const job = newJob({ queue: 'default', data: { $kiq: 'key' }, opts: attempts ? { attempts } : {} });
  await backend.add(job);
  await backend.claim({ queue: 'default', max: 1, leaseMs: 10 });
  await advance(20);
  const worker = kiq.worker({ concurrency: 1 });
  const state = async () => (await backend.get(job))?.state;
  return { worker, events: recordEvents(worker), state };
}

const patient = { minMs: 60_000, maxMs: 60_000 };

it('starts new, delayed and retried jobs on time while it is idle', async () => {
  const kiq = testKiq({ idleWait: patient });
  const startedAt: number[] = [];
  const backoff = { type: 'fixed', delay: 700 } as const;
  const task = kiq.task('t', { attempts: 2, backoff }, (fails: boolean) => {
    startedAt.push(Date.now() - 1_700_000_000_000);
    if (fails) throw new Error('boom');
  });
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(5_000);
  await task.kiq(false);
  await advance(1_000);
  await task.kiq(true, { delay: 2_000 });
  await advance(4_000);
  expect(startedAt).toEqual([5_000, 8_000, 8_700]);
  await worker.close();
});

it('claims once more, a little later, when it was woken but found nothing', async () => {
  const backend = memoryBackend();
  const claimedAt: number[] = [];
  let hidden = false;
  const lagging: Backend = {
    ...backend,
    async claim(args) {
      claimedAt.push(Date.now() - 1_700_000_000_000);
      return hidden ? [] : backend.claim(args);
    },
  };
  const kiq = testKiq({ backend: lagging, idleWait: patient });
  const task = kiq.task('t', () => {});
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(1_000);
  hidden = true;
  const handle = await task.kiq();
  await advance(50);
  hidden = false;
  await advance(50);
  expect(claimedAt.slice(0, 3)).toEqual([0, 1_000, 1_100]);
  expect(await kiq.get(handle)).toMatchObject({ state: 'completed' });
  await worker.close();
});

it('looks again soon when a job is due but the backend did not hand it out', async () => {
  let claims = 0;
  const backend: Backend = {
    ...memoryBackend(),
    nextRunAt: async () => 0,
    claim: async () => {
      claims += 1;
      return [];
    },
  };
  const kiq = testKiq({ backend, idleWait: patient });
  const worker = kiq.worker({ queues: ['q'], concurrency: 1 });
  await worker.start();
  await advance(1_000);
  expect(claims).toBe(11);
  await worker.close();
});

it('reports a watcher that fails to close', async () => {
  const backend = memoryBackend();
  const close = () => Promise.reject(new Error('stuck'));
  const watch: Backend['watch'] = (args) => ({ ...backend.watch(args), close });
  const worker = testKiq({ backend: { ...backend, watch } }).worker({ queues: ['q'], concurrency: 1 });
  const events = recordEvents(worker);
  await worker.start();
  await worker.close();
  expect(events).toEqual(['error stuck']);
});

it('closes at once when a claim fails while it closes', async () => {
  const { promise, reject } = Promise.withResolvers<never>();
  const backend: Backend = { ...memoryBackend(), claim: () => promise };
  const kiq = testKiq({ backend, idleWait: { minMs: 60_000, maxMs: 60_000 } });
  kiq.task('t', () => {});
  const worker = kiq.worker({ concurrency: 1 });
  const events = recordEvents(worker);
  await worker.start();
  await advance(0);
  const closed = worker.close();
  reject(new Error('down'));
  await closed;
  expect(events).toEqual(['error down']);
});

it('lets a handler change its job until the handler loses it', async () => {
  const kiq = testKiq();
  const changes: Promise<unknown>[] = [];
  const task = kiq.task('t', async (_: { page: number }, ctx) => {
    await ctx.updateData({ page: 2 });
    await ctx.updateProgress({ percent: 50 });
    changes.push(until(500).then(() => ctx.updateProgress('late')));
    changes.push(until(500).then(() => ctx.updateData('late')));
    return [ctx.job.data, ctx.job.progress];
  });
  const handle = await task.kiq({ page: 1 });
  const worker = kiq.worker({ concurrency: 1 });
  const progress: unknown[] = [];
  worker.on('progress', (job, value) => progress.push([job.id, value]));
  await worker.start();
  await advance(100);
  const settled = Promise.allSettled(changes);
  await advance(1_000);
  const error = expect.objectContaining({ message: expect.stringContaining('no longer runs') });
  expect(await settled).toEqual([
    { status: 'rejected', reason: error },
    { status: 'rejected', reason: error },
  ]);
  expect(progress).toEqual([[handle.id, { percent: 50 }]]);
  expect(await kiq.get(handle)).toMatchObject({
    data: { page: 2 },
    progress: { percent: 50 },
    result: [{ page: 2 }, { percent: 50 }],
  });
  await worker.close();
});

it('refuses changes from a handler that ran into its time limit', async () => {
  const kiq = testKiq();
  const changes: Promise<void>[] = [];
  const task = kiq.task('t', { timeoutMs: 100 }, async (_: void, ctx) => {
    await until(200);
    changes.push(ctx.updateProgress(1));
    await Promise.allSettled(changes);
  });
  await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(150);
  const settled = until(100).then(() => Promise.allSettled(changes));
  await advance(500);
  expect(await settled).toMatchObject([{ status: 'rejected' }]);
  await worker.close();
});

it('gives a discarded job no other attempt', async () => {
  const kiq = testKiq();
  const task = kiq.task('t', { attempts: 5 }, (_: void, ctx) => {
    ctx.discard();
    throw new Error('boom');
  });
  const handle = await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(1_000);
  expect(await kiq.get(handle)).toMatchObject({ state: 'failed', error: 'boom', attemptsMade: 1 });
  await worker.close();
});

describe('a custom backoff function', () => {
  const run = async (backoffDelay: BackoffDelay, attempts = 3) => {
    const kiq = testKiq();
    const startedAt: number[] = [];
    const opts = { attempts, backoff: { type: 'custom', name: 'bank', options: { slow: true } } } as const;
    const task = kiq.task('t', opts, async (data: { url: string }) => {
      startedAt.push(Date.now() - 1_700_000_000_000);
      throw new Error(`no answer from ${data.url}`);
    });
    const handle = await task.kiq({ url: 'bank.example' });
    const worker = kiq.worker({ concurrency: 1, backoffDelay });
    await worker.start();
    await advance(20_000);
    await worker.close();
    return { startedAt, job: await kiq.get(handle) };
  };

  it('gets the error, the job and its options, and may be async', async () => {
    const seen: FailedAttempt[] = [];
    const { startedAt } = await run(async (failed) => {
      seen.push(failed);
      return failed.attempt * 1_000;
    });
    expect(startedAt).toEqual([0, 1_000, 3_000]);
    expect(seen).toMatchObject([
      {
        attempt: 1,
        backoff: { type: 'custom', name: 'bank', options: { slow: true } },
        error: new Error('no answer from bank.example'),
        job: { name: 't', data: { url: 'bank.example' } },
      },
      { attempt: 2 },
    ]);
  });

  it('fails the job when it returns -1', async () => {
    const { startedAt, job } = await run(() => -1);
    expect(startedAt).toEqual([0]);
    expect(job).toMatchObject({ state: 'failed', error: 'no answer from bank.example' });
  });

  it('retries at once when the wait is already over', async () => {
    const { startedAt } = await run(() => -500);
    expect(startedAt).toEqual([0, 0, 0]);
  });

  it.each<[string, BackoffDelay]>([
    ['the backoff function returned NaN', () => Number.NaN],
    ['no such rule', () => Promise.reject(new Error('no such rule'))],
    ['this worker has no function for the backoff bank', builtInBackoffDelay],
  ])('fails the job when it breaks: %s', async (reason, backoffDelay) => {
    const { startedAt, job } = await run(backoffDelay);
    expect(startedAt).toEqual([0]);
    expect(job).toMatchObject({
      state: 'failed',
      error: `no answer from bank.example (not retried: ${reason})`,
    });
  });
});

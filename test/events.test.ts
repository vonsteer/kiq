import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { memoryBackend } from '../src/backends/memory.js';
import type { QueueEvents } from '../src/events.js';
import type { Kiq } from '../src/kiq.js';
import type { Backend, EventBus, JobEvent } from '../src/types.js';
import { newJob } from './conformance.js';
import { advance, testKiq } from './helpers.js';

beforeEach(() => void vi.useFakeTimers({ now: 1_700_000_000_000 }));
afterEach(() => void vi.useRealTimers());

const quietLog = { debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() };

/** A memory backend whose event bus differs in some methods. */
function backendWithBus(change: Partial<EventBus>): Backend {
  const backend = memoryBackend();
  if (!backend.events) throw new Error('the memory backend has events');
  return { ...backend, events: { ...backend.events, ...change } };
}

function record(events: QueueEvents): JobEvent[] {
  const heard: JobEvent[] = [];
  for (const type of ['active', 'completed', 'failed', 'retrying', 'stalled', 'progress'] as const) {
    events.on(type, (event: JobEvent) => heard.push(event));
  }
  return heard;
}

function twoProcesses(): { workers: Kiq; listeners: Kiq } {
  const backend = memoryBackend();
  return { workers: testKiq({ backend, events: true }), listeners: testKiq({ backend, events: true }) };
}

it('tells other processes what a worker does with a job, without its data', async () => {
  const { workers, listeners } = twoProcesses();
  const task = workers.task('t', { queue: 'q', attempts: 2 }, async (fails: boolean, ctx) => {
    await ctx.updateProgress('secret');
    if (fails) throw new Error('boom');
    return 'secret';
  });
  const events = listeners.events({ queue: 'q' });
  const other = record(listeners.events({ queue: 'other' }));
  const heard = record(events);
  await events.ready();
  await task.kiq(false, { jobId: 'good' });
  await task.kiq(true, { jobId: 'bad' });
  const worker = workers.worker({ concurrency: 1 });
  await worker.start();
  await advance(100);
  await worker.close();

  const [good, bad] = ['good', 'bad'].map((id) => ({ id, queue: 'q', name: 't' }));
  expect(heard).toEqual([
    { type: 'active', ...good },
    { type: 'progress', ...good },
    { type: 'completed', ...good },
    { type: 'active', ...bad },
    { type: 'progress', ...bad },
    { type: 'retrying', ...bad, error: 'boom' },
    { type: 'active', ...bad },
    { type: 'progress', ...bad },
    { type: 'failed', ...bad, error: 'boom' },
  ]);
  expect(other).toEqual([]);
});

it('tells that a job stalled and failed, and shortens a long error', async () => {
  const backend = memoryBackend();
  const kiq = testKiq({ backend, events: true });
  kiq.task('other', async () => {});
  const events = kiq.events({ queue: 'default' });
  const heard = record(events);
  await events.ready();
  const name = 'n'.repeat(2_000);
  const job = { ...newJob({ queue: 'default' }), name };
  await backend.add(job);
  await backend.claim({ queue: 'default', max: 1, leaseMs: 10 });
  await advance(20);
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(50);
  await events.close();
  await backend.events?.publish({ queue: 'default', message: 'nobody hears this' });
  await worker.close();

  const fields = { id: job.id, queue: 'default', name };
  expect(heard).toEqual([
    { type: 'stalled', ...fields },
    { type: 'failed', ...fields, error: `no task named ${name}`.slice(0, 1_000) },
  ]);
});

it('publishes nothing, and has no events, unless they are switched on', async () => {
  const publish = vi.fn<EventBus['publish']>(async () => {});
  const kiq = testKiq({ backend: backendWithBus({ publish }) });
  await kiq.task('t', async () => {}).kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(50);
  await worker.close();
  expect(publish).not.toHaveBeenCalled();
  expect(() => kiq.events({ queue: 'default' })).toThrow('need createKiq({ events: true })');
});

it('refuses events on a backend without them', () => {
  const { events: _, ...backend } = memoryBackend();
  const refusal = 'events is not supported by the memory backend';
  expect(() => testKiq({ backend, events: true })).toThrow(refusal);
  expect(() => testKiq({ backend }).events({ queue: 'q' })).toThrow(refusal);
});

it('finishes jobs while events are slow or fail, and logs the failures', async () => {
  const sending = Promise.withResolvers<void>();
  const backend = backendWithBus({ publish: () => sending.promise });
  const kiq = testKiq({ backend, events: true, logger: quietLog });
  const handle = await kiq.task('t', async () => 'done').kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(50);
  expect(await handle.result()).toBe('done');
  let isClosed = false;
  const closing = worker.close().then(() => {
    isClosed = true;
  });
  await advance(50);
  expect(isClosed).toBe(false);
  sending.reject(new Error('no bus'));
  await closing;
  expect(quietLog.error).toHaveBeenCalledWith('kiq event error', new Error('no bus'));
});

it('closes a worker whose events never arrive', async () => {
  const backend = backendWithBus({ publish: () => new Promise(() => {}) });
  const kiq = testKiq({ backend, events: true });
  await kiq.task('t', async () => {}).kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(50);
  const closing = worker.close();
  await advance(1_100);
  await closing;
});

it('listens again after it lost the connection, until it is closed', async () => {
  const lost: (() => void)[] = [];
  const outcomes = [Promise.resolve(), Promise.reject(new Error('down')), Promise.resolve()];
  const close = vi.fn();
  const subscribe = vi.fn<EventBus['subscribe']>(({ onLost }) => {
    lost.push(onLost);
    return { ready: outcomes.shift() ?? Promise.reject(new Error('closed')), close };
  });
  const events = testKiq({ backend: backendWithBus({ subscribe }), events: true }).events({ queue: 'q' });
  const errors: string[] = [];
  events.on('error', ({ message }) => errors.push(message));
  await events.ready();
  lost.at(-1)?.();
  await advance(999);
  expect(subscribe).toHaveBeenCalledTimes(2);
  await advance(1);
  expect(subscribe).toHaveBeenCalledTimes(3);
  lost.at(-1)?.();
  await events.close();
  await advance(5_000);
  expect(subscribe).toHaveBeenCalledTimes(4);
  expect(close).toHaveBeenCalledTimes(1);
  expect(errors).toEqual(['down']);
});

it('reports messages it can not read and listeners that throw', async () => {
  const backend = memoryBackend();
  const events = testKiq({ backend, events: true, logger: quietLog }).events({ queue: 'q' });
  const heard = record(events);
  events.on('completed', () => {
    throw new Error('listener');
  });
  const { id, queue, name } = newJob({ queue: 'q' });
  for (const message of ['nope', '{"type":"x"}', { type: 'x' }, { type: 'failed' }, { type: 'completed' }]) {
    const text = typeof message === 'string' ? message : JSON.stringify({ ...message, id, queue, name });
    await backend.events?.publish({ queue: 'q', message: text });
  }
  expect(quietLog.error.mock.calls.slice(-5).map(([, error]) => error.message)).toEqual([
    'stored JSON does not parse',
    'id is not a string',
    'unknown event x',
    'error is not a string',
    'listener',
  ]);
  expect(heard).toEqual([{ type: 'completed', id, queue, name }]);
});

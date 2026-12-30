import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { memoryBackend } from '../src/backends/memory.js';
import type { Middleware } from '../src/middleware.js';
import type { Backend, BackendCapabilities, PayloadStore } from '../src/types.js';
import { advance, recordEvents, testKiq } from './helpers.js';

beforeEach(() => void vi.useFakeTimers());
afterEach(() => void vi.useRealTimers());

function backendWith(capabilities: Partial<BackendCapabilities>): Backend {
  const backend = memoryBackend();
  return { ...backend, capabilities: { ...backend.capabilities, ...capabilities } };
}

function fakeStore(): PayloadStore & { objects: Map<string, string> } {
  const objects = new Map<string, string>();
  return {
    objects,
    thresholdBytes: 100,
    put: async ({ key, body }) => void objects.set(key, body),
    get: async ({ key }) => objects.get(key) ?? 'missing',
  };
}

it('merges defaults, task options and job options', async () => {
  const kiq = testKiq();
  const task = kiq.task('t', { attempts: 3, priority: 2 }, async () => {});
  const handle = await task.kiq(undefined, { priority: 1, jobId: 'x', delay: 50 });
  expect(await kiq.get(handle)).toMatchObject({
    id: 'x',
    state: 'delayed',
    opts: { attempts: 3, priority: 1 },
  });
});

it('returns the existing job for a jobId that is taken', async () => {
  const kiq = testKiq();
  const task = kiq.task('t', async (data: string) => data);
  await task.kiq('first', { jobId: 'x' });
  await task.kiq('second', { jobId: 'x' });
  expect(await kiq.jobs({ queue: 'default', state: 'waiting' })).toMatchObject([{ id: 'x', data: 'first' }]);
});

it('runs middleware as an onion, and meta reaches the worker', async () => {
  const calls: string[] = [];
  const layer = (name: string): Middleware => ({
    async send(job, next) {
      calls.push(`${name} send`);
      job.meta = { ...job.meta, [name]: 'yes' };
      return next();
    },
    async run(job, _, next) {
      calls.push(`${name} in ${Object.keys(job.meta)}`);
      const result = await next();
      calls.push(`${name} out ${result}`);
      return result;
    },
  });
  const kiq = testKiq({ middleware: [layer('a'), {}, layer('b')] });
  const task = kiq.task('t', async () => 'done');
  await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(50);
  expect(calls).toEqual(['a send', 'b send', 'a in a,b', 'b in a,b', 'b out done', 'a out done']);
  await worker.close();
});

it('offloads big payloads and results, and nobody sees the pointer', async () => {
  const store = fakeStore();
  const kiq = testKiq({ payloadStore: store });
  const seen: string[] = [];
  const task = kiq.task('t', async (data: string) => {
    seen.push(data);
    return data.toUpperCase();
  });
  const big = 'x'.repeat(200);
  const handle = await task.kiq(big);
  const worker = kiq.worker({ concurrency: 1 });
  worker.on('completed', (job) => seen.push(String(job.data)));
  await worker.start();
  await advance(50);
  expect(seen).toEqual([big, big]);
  expect(await handle.result()).toBe(big.toUpperCase());
  expect(store.objects.size).toBe(2);
  expect(await kiq.jobs({ queue: 'default', state: 'completed' })).toMatchObject([{ data: big }]);
  await worker.close();
});

it('offloads a small result that does not fit next to its data', async () => {
  const store = { ...fakeStore(), thresholdBytes: 80 };
  const kiq = testKiq({ backend: backendWith({ maxPayloadBytes: 100 }), payloadStore: store });
  const task = kiq.task('t', async (data: string) => data);
  const handle = await task.kiq('x'.repeat(60));
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(50);
  expect(await handle.result()).toBe('x'.repeat(60));
  expect(store.objects.size).toBe(1);
  await worker.close();
});

it('does not touch the payload of a job when a second one has the same jobId', async () => {
  const kiq = testKiq({ payloadStore: fakeStore() });
  const task = kiq.task('t', async (data: string) => data);
  const handle = await task.kiq('a'.repeat(200), { jobId: 'x' });
  await task.kiq('b'.repeat(200), { jobId: 'x' });
  expect(await kiq.get(handle)).toMatchObject({ data: 'a'.repeat(200) });
});

it('refuses payloads over the limit, and payloads that look like a pointer', async () => {
  const kiq = testKiq({ backend: backendWith({ maxPayloadBytes: 100 }) });
  const task = kiq.task('t', async (data: unknown) => data);
  await expect(task.kiq('x'.repeat(200))).rejects.toMatchObject({ code: 'KIQ_PAYLOAD_TOO_LARGE' });
  await expect(task.kiq({ $kiq: 'someone/elses/key' })).rejects.toMatchObject({ code: 'KIQ_UNSUPPORTED' });
});

it('fails a job, without retries, when its result does not fit next to its data', async () => {
  const kiq = testKiq({ backend: backendWith({ maxPayloadBytes: 100 }) });
  const task = kiq.task('t', { attempts: 3 }, async (data: string) => data);
  await task.kiq('x'.repeat(60));
  const worker = kiq.worker({ concurrency: 1 });
  const events = recordEvents(worker);
  await worker.start();
  await advance(50);
  expect(events).toEqual(['active 1', expect.stringContaining('failed payload is 62 bytes')]);
  await worker.close();
});

it.each([-1, 1.5, Number.NaN])('refuses to keep %d finished jobs', async (count) => {
  const task = testKiq().task('t', async () => {});
  await expect(task.kiq(undefined, { keepCompletedCount: count })).rejects.toThrow(RangeError);
  await expect(task.kiq(undefined, { keepFailedCount: count })).rejects.toThrow('keepFailedCount must be');
});

it('returns the handle of the job that holds the deduplication id', async () => {
  const kiq = testKiq();
  const task = kiq.task('t', { deduplication: { id: 'only-one' } }, async (name: string) => name);
  const first = await task.kiq('first');
  const second = await task.kiq('second');
  expect(second.id).toBe(first.id);
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(50);
  expect(await second.result()).toBe('first');
  expect((await task.kiq('third')).id).not.toBe(first.id);
  await worker.close();
});

it.each([
  [{ id: '' }, 'deduplication.id must be a text'],
  [{ id: 'x', ttlMs: 0 }, 'deduplication.ttlMs must be more than 0, got 0'],
  [{ id: 'x', ttlMs: Number.POSITIVE_INFINITY }, 'deduplication.ttlMs must be more than 0'],
])('refuses the deduplication %o', async (deduplication, message) => {
  const task = testKiq().task('t', async () => {});
  await expect(task.kiq(undefined, { deduplication })).rejects.toThrow(message);
});

it('refuses options the backend cannot honour', async () => {
  const backend = backendWith({ priority: false, maxDelayMs: 1_000, deduplication: false });
  const task = testKiq({ backend }).task('t', async () => {});
  await expect(task.kiq(undefined, { priority: 1 })).rejects.toThrow(
    'priority is not supported by the memory',
  );
  await expect(task.kiq(undefined, { delay: 1_001 })).rejects.toMatchObject({ code: 'KIQ_UNSUPPORTED' });
  await expect(task.kiq(undefined, { deduplication: { id: 'x' } })).rejects.toThrow('deduplication is not');
});

it('resolves, rejects or times out while waiting for a result', async () => {
  const kiq = testKiq();
  const task = kiq.task('t', async (ok: boolean) => {
    if (!ok) throw new Error('boom');
    return 'fine';
  });
  const good = await task.kiq(true);
  const bad = await task.kiq(false);
  const late = expect(good.result({ timeout: 100 })).rejects.toMatchObject({ code: 'KIQ_TIMEOUT' });
  await advance(100);
  await late;
  const worker = kiq.worker({ concurrency: 2 });
  await worker.start();
  await advance(50);
  expect(await good.result()).toBe('fine');
  await expect(bad.result()).rejects.toThrow('boom');
  await expect(kiq.handle({ queue: 'default', id: 'nope' }).result()).rejects.toThrow('does not exist');
  await worker.close();
});

it('runs a delayed job now', async () => {
  const kiq = testKiq();
  const task = kiq.task('t', async () => {});
  const handle = await task.kiq(undefined, { delay: 60_000 });
  expect(await handle.runNow()).toBe(true);
  expect(await handle.state()).toBe('waiting');
  expect(await kiq.handle({ queue: 'default', id: 'missing' }).runNow()).toBe(false);
});

it('cancels a waiting job', async () => {
  const kiq = testKiq();
  const task = kiq.task('t', async () => {});
  const handle = await task.kiq();
  expect(await handle.cancel()).toBe(true);
  expect(await handle.state()).toBeNull();
  expect(await handle.cancel()).toBe(false);
});

it('refuses two tasks with the same name on one queue', () => {
  const kiq = testKiq();
  kiq.task('t', async () => {});
  kiq.task('t', { queue: 'other' }, async () => {});
  expect(() => kiq.task('t', async () => {})).toThrow('already has a task named t');
});

it('shows the real payload in events of a job that stalled out', async () => {
  const backend = memoryBackend();
  const kiq = testKiq({ backend, payloadStore: fakeStore() });
  const task = kiq.task('t', async (data: string) => data);
  await task.kiq('x'.repeat(200));
  await backend.claim({ queue: 'default', max: 1, leaseMs: 10 });
  await advance(20);
  const worker = kiq.worker({ concurrency: 1 });
  const seen: unknown[] = [];
  worker.on('stalled', (job) => seen.push(job.data));
  worker.on('failed', (job) => seen.push(job.data));
  await worker.start();
  await advance(50);
  expect(seen).toEqual(['x'.repeat(200), 'x'.repeat(200)]);
  await worker.close();
});

it('runs a job with attempts 0 once', async () => {
  const kiq = testKiq();
  const task = kiq.task('t', { attempts: 0 }, async () => 'ran');
  const handle = await task.kiq();
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await advance(50);
  expect(await handle.result()).toBe('ran');
  await worker.close();
});

it('refuses to read an offloaded payload without a payloadStore', async () => {
  const backend = memoryBackend();
  const ref = { queue: 'default', id: 'a' };
  await backend.add({ ...ref, name: 't', data: { $kiq: 'key' }, meta: {}, opts: {}, runAt: 0, createdAt: 0 });
  await expect(testKiq({ backend }).get(ref)).rejects.toMatchObject({ code: 'KIQ_UNSUPPORTED' });
});

import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { memoryBackend } from '../src/backends/memory.js';
import { KiqUnsupportedError } from '../src/errors.js';
import type { ScheduleOptions } from '../src/scheduler.js';
import type { Backend } from '../src/types.js';
import { advance, testKiq } from './helpers.js';

const HOUR = 3_600_000;

beforeEach(() => void vi.useFakeTimers({ now: new Date('2026-01-05T12:00:00Z') }));
afterEach(() => void vi.useRealTimers());

function startProcess(args: { backend: Backend; when: ScheduleOptions; ranAt: string[] }) {
  const kiq = testKiq({ backend: args.backend, idleWait: { minMs: 10, maxMs: 1_000 } });
  const task = kiq.task('report', { keepCompletedMs: 0 }, () => {
    args.ranAt.push(new Date(Math.floor(Date.now() / 1_000) * 1_000).toISOString());
  });
  kiq.schedule(task, undefined, args.when);
  const worker = kiq.worker({ concurrency: 1 });
  void worker.start();
  return { kiq, worker };
}

it('runs each slot once with 3 schedulers', async () => {
  const backend = memoryBackend();
  const ranAt: string[] = [];
  const when = { name: 'often', every: 10_000 };
  const processes = [1, 2, 3].map(() => startProcess({ backend, when, ranAt }));
  await advance(31_500);
  expect(ranAt).toEqual(['2026-01-05T12:00:10.000Z', '2026-01-05T12:00:20.000Z', '2026-01-05T12:00:30.000Z']);
  await Promise.all(processes.map(({ worker }) => worker.close()));
});

it('follows the time zone of a cron, and does not run a past slot on first start', async () => {
  const ranAt: string[] = [];
  const when = { name: 'digest', cron: '0 1 * * *', tz: 'America/Mexico_City' };
  const { worker } = startProcess({ backend: memoryBackend(), when, ranAt });
  await advance(44 * HOUR);
  expect(ranAt).toEqual(['2026-01-06T07:00:00.000Z', '2026-01-07T07:00:00.000Z']);
  await worker.close();
});

it('runs one missed slot after all workers were down for 3', async () => {
  const backend = memoryBackend();
  const ranAt: string[] = [];
  const when = { name: 'hourly', cron: '0 * * * *', tz: 'UTC' };
  const before = startProcess({ backend, when, ranAt });
  await advance(1_000);
  await before.worker.close();
  await advance(3.5 * HOUR);
  expect(ranAt).toEqual([]);
  const after = startProcess({ backend, when, ranAt });
  await advance(60_000);
  expect(ranAt).toEqual(['2026-01-05T15:30:01.000Z']);
  await advance(HOUR);
  expect(ranAt).toHaveLength(2);
  await after.worker.close();
});

it('does not run a weekly slot again when a worker restarts days later', async () => {
  const backend = memoryBackend();
  const ranAt: string[] = [];
  const when = { name: 'weekly', cron: '0 13 * * 1', tz: 'UTC' };
  const first = startProcess({ backend, when, ranAt });
  await advance(2 * HOUR);
  await first.worker.close();
  await advance(72 * HOUR);
  const second = startProcess({ backend, when, ranAt });
  await advance(HOUR);
  expect(ranAt).toHaveLength(1);
  await second.worker.close();
});

it('waits to add a slot that is further away than the backend can delay', async () => {
  const memory = memoryBackend();
  const backend = { ...memory, capabilities: { ...memory.capabilities, maxDelayMs: HOUR / 30 } };
  const ranAt: string[] = [];
  const { kiq, worker } = startProcess({
    backend,
    when: { name: 'daily', cron: '0 0 * * *', tz: 'UTC' },
    ranAt,
  });
  await advance(HOUR);
  expect(await kiq.counts({ queue: 'default' })).toMatchObject({ delayed: 0 });
  await advance(11 * HOUR - 30_000);
  expect(await kiq.counts({ queue: 'default' })).toMatchObject({ delayed: 1 });
  await advance(12 * HOUR);
  expect(ranAt).toEqual(['2026-01-06T00:00:00.000Z']);
  await worker.close();
});

it('removes the next slot when a schedule is removed or replaced', async () => {
  const ranAt: string[] = [];
  const { kiq, worker } = startProcess({
    backend: memoryBackend(),
    when: { name: 'x', cron: '0 * * * *', tz: 'UTC' },
    ranAt,
  });
  await advance(100);
  const task = kiq.task('other', async () => {});
  kiq.schedule(task, undefined, { name: 'x', cron: '30 * * * *', tz: 'UTC' });
  await advance(100);
  expect(await kiq.jobs({ queue: 'default', state: 'delayed' })).toMatchObject([
    { id: 'cron:x:2026-01-05T12:30:00.000Z', name: 'other' },
  ]);
  expect(await kiq.unschedule('x')).toBe(true);
  expect(await kiq.unschedule('x')).toBe(false);
  expect(await kiq.counts({ queue: 'default' })).toMatchObject({ delayed: 0 });
  await worker.close();
});

it('refuses a schedule that makes no sense', () => {
  const kiq = testKiq();
  const task = kiq.task('t', async () => {});
  expect(() => kiq.schedule(task, undefined, { name: 'x', cron: 'nope' })).toThrow();
  expect(() => kiq.schedule(task, undefined, { name: 'x', every: 0 })).toThrow(RangeError);
});

it('adds no more slots when it stops while it adds one', async () => {
  const backend = memoryBackend();
  const kiq = testKiq({ backend });
  const task = kiq.task('t', async () => {});
  kiq.schedule(task, undefined, { name: 'often', every: 1_000 });
  const add = vi.spyOn(backend, 'add');
  kiq.startScheduler();
  await kiq.stopScheduler();
  expect(add).toHaveBeenCalledTimes(1);
  await advance(10_000);
  expect(add).toHaveBeenCalledTimes(1);
});

it('unschedules on a backend that can not cancel, and passes other errors on', async () => {
  const errors = [new KiqUnsupportedError({ option: 'cancelling a job', by: 'test' }), new Error('down')];
  const remove = () => Promise.reject(errors.shift());
  const backend = { ...memoryBackend(), remove };
  const { kiq, worker } = startProcess({ backend, when: { name: 'x', every: HOUR }, ranAt: [] });
  await advance(100);
  expect(await kiq.unschedule('x')).toBe(true);
  kiq.schedule(
    kiq.task('other', async () => {}),
    undefined,
    { name: 'y', every: HOUR },
  );
  await advance(100);
  await expect(kiq.unschedule('y')).rejects.toThrow('down');
  await worker.close();
});

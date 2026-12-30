import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { memoryBackend } from '../src/backends/memory.js';
import type { Kiq } from '../src/kiq.js';
import { advance, testKiq, until } from './helpers.js';

beforeEach(() => void vi.useFakeTimers({ now: 1_700_000_000_000 }));
afterEach(() => void vi.useRealTimers());

function slowTask(kiq: Kiq): { kiq(label: string): Promise<unknown>; steps: string[] } {
  const steps: string[] = [];
  const task = kiq.task('slow', async (label: string) => {
    steps.push(`start ${label}`);
    await until(1_000);
    steps.push(`end ${label}`);
  });
  return { kiq: (label) => task.kiq(label), steps };
}

describe('worker.pause', () => {
  it('waits for the running job and takes no other until it resumes', async () => {
    const kiq = testKiq();
    const task = slowTask(kiq);
    const worker = kiq.worker({ concurrency: 1 });
    await worker.start();
    await task.kiq('a');
    await task.kiq('b');
    await advance(100);
    const paused = worker.pause().then(() => task.steps.push('paused'));
    await advance(3_000);
    await paused;
    expect(task.steps).toEqual(['start a', 'end a', 'paused']);
    worker.resume();
    await advance(1_500);
    expect(task.steps.slice(3)).toEqual(['start b', 'end b']);
    await worker.close();
  });

  it('counts jobs from before the pause towards the concurrency', async () => {
    const kiq = testKiq();
    const task = slowTask(kiq);
    const worker = kiq.worker({ concurrency: 1 });
    await worker.start();
    await task.kiq('a');
    await task.kiq('b');
    await advance(100);
    void worker.pause();
    worker.resume();
    worker.resume();
    await advance(3_000);
    expect(task.steps).toEqual(['start a', 'end a', 'start b', 'end b']);
    await worker.close();
  });

  it('works before the start, and a closed worker does not resume', async () => {
    const kiq = testKiq();
    const task = slowTask(kiq);
    const worker = kiq.worker({ concurrency: 1 });
    await worker.pause();
    await worker.start();
    await task.kiq('a');
    await advance(100);
    expect(task.steps).toEqual([]);
    await worker.close();
    worker.resume();
    await worker.start();
    await advance(100);
    expect(task.steps).toEqual([]);
  });
});

describe('kiq.pause', () => {
  it('stops one queue in every process within 5 seconds, until it is resumed', async () => {
    const backend = memoryBackend();
    const [producer, consumer] = [testKiq({ backend }), testKiq({ backend })];
    const seen: string[] = [];
    consumer.task('t', { queue: 'mail' }, async () => void seen.push('mail'));
    consumer.task('t', { queue: 'other' }, async () => void seen.push('other'));
    const send = (queue: string) => producer.add({ queue, name: 't', data: null });
    const worker = consumer.worker({ concurrency: 1 });
    await worker.start();

    await producer.pause({ queue: 'mail' });
    expect(await consumer.pausedQueues()).toEqual(['mail']);
    await advance(5_000);
    await Promise.all([send('mail'), send('other')]);
    await advance(20_000);
    expect(seen).toEqual(['other']);

    await producer.resume({ queue: 'mail' });
    await advance(5_100);
    expect(seen).toEqual(['other', 'mail']);
    await worker.close();
  });

  it('takes effect at once in its own process, also for a worker that starts later', async () => {
    const kiq = testKiq();
    const task = slowTask(kiq);
    const workers = [kiq.worker({ concurrency: 1 }), kiq.worker({ concurrency: 1 })];
    await workers[0]?.start();
    await kiq.pause({ queue: 'default' });
    await workers[1]?.start();
    await task.kiq('a');
    await advance(1_000);
    expect(task.steps).toEqual([]);
    await kiq.resume({ queue: 'default' });
    await advance(100);
    expect(task.steps).toEqual(['start a']);
    await advance(1_000);
    await Promise.all(workers.map((worker) => worker.close()));
  });

  it('keeps working when it can not tell which queues are paused', async () => {
    const error = vi.fn();
    const backend = memoryBackend();
    vi.spyOn(backend, 'pausedQueues').mockRejectedValueOnce(new Error('down'));
    const kiq = testKiq({ backend, logger: { ...console, error } });
    const task = slowTask(kiq);
    const worker = kiq.worker({ concurrency: 1 });
    await worker.start();
    await task.kiq('a');
    await advance(100);
    expect(task.steps).toEqual(['start a']);
    expect(error).toHaveBeenCalledWith('kiq pause error', new Error('down'));
    await advance(1_000);
    await worker.close();
  });

  it('ignores a slow answer from before the last change', async () => {
    const memory = memoryBackend();
    let delayMs = 1_000;
    const pausedQueues = async () => {
      const queues = await memory.pausedQueues();
      await until(delayMs);
      return queues;
    };
    const kiq = testKiq({ backend: { ...memory, pausedQueues } });
    const task = slowTask(kiq);
    const worker = kiq.worker({ concurrency: 1 });
    await worker.start();
    delayMs = 10;
    const paused = kiq.pause({ queue: 'default' });
    await advance(10);
    await paused;
    await task.kiq('a');
    await advance(2_000);
    expect(task.steps).toEqual([]);
    await worker.close();
  });
});

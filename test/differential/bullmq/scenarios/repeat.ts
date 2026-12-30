import { expect } from 'vitest';
import { recordGaps, sleepUntilOffset } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const repeat: Scenario = {
  name: 'repeat every 500 ms with 2 workers',
  async run({ queue, worker, observe, time }) {
    const processes = [queue(), queue()];
    const startedAt: number[] = [];
    const processor = async (): Promise<void> => void startedAt.push(Date.now());
    worker(processor);
    worker(processor);
    await sleepUntilOffset({ everyMs: 500, offsetMs: 20 });
    const scheduledAt = Date.now();
    await Promise.all(
      processes.map((jobs) => jobs.upsertJobScheduler('ticker', { every: 500 }, { name: 'tick' })),
    );
    await expect.poll(() => startedAt.length, { interval: 5, timeout: 10_000 }).toBe(3);
    const removed: boolean[] = [];
    for (const jobs of processes) removed.push(await jobs.removeJobScheduler('ticker'));
    observe('removed in each process', removed);
    time('first run', (startedAt[0] ?? 0) - scheduledAt);
    recordGaps({ time }, startedAt);
  },
};

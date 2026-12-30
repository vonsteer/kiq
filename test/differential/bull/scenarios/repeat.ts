import { expect } from 'vitest';
import { recordGaps, sleepUntilOffset } from '../../trace.js';
import type { Processor, Scenario } from '../run-scenario.js';

export const repeat: Scenario = {
  name: 'repeat every 500 ms with 2 workers',
  async run({ queue, worker, time, observe }) {
    const processes = [queue(), queue()];
    const startedAt: number[] = [];
    const repeats: unknown[] = [];
    const processor: Processor = async (job) => {
      startedAt.push(Date.now());
      repeats.push(job.opts.repeat !== undefined);
    };
    worker(processor);
    worker(processor);
    await sleepUntilOffset({ everyMs: 500, offsetMs: 20 });
    const scheduledAt = Date.now();
    await Promise.all(processes.map((jobs) => jobs.add({ label: 'tick' }, { repeat: { every: 500 } })));
    await expect.poll(() => startedAt.length, { interval: 5, timeout: 10_000 }).toBe(3);
    const [first] = processes;
    const [listed] = (await first?.getRepeatableJobs()) ?? [];
    if (listed) await first?.removeRepeatableByKey(listed.key);
    observe('listed', [listed?.name, listed?.id, listed?.every, listed?.cron, listed?.tz]);
    observe('repeats left', await first?.getRepeatableCount());
    for (const jobs of processes) await jobs.removeRepeatable({ every: 500 });
    observe('job.opts.repeat', repeats);
    time('first run', (startedAt[0] ?? 0) - scheduledAt);
    recordGaps({ time }, startedAt);
  },
};

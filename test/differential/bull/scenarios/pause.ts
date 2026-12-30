import { setTimeout as sleep } from 'node:timers/promises';
import { expect } from 'vitest';
import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const pause: Scenario = {
  name: 'pause and resume',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    const steps: string[] = [];
    const pausing = worker(async (job) => {
      steps.push(`start ${job.data.label}`);
      await sleep(300);
      steps.push(`end ${job.data.label}`);
    });
    const addWhilePaused = async (label: string): Promise<void> => {
      await jobs.add({ label });
      await sleep(500);
      observe(`steps before ${label}`, [...steps]);
      observe(`paused here and everywhere before ${label}`, [
        await pausing.isPaused(true),
        await pausing.isPaused(),
      ]);
    };
    await jobs.add({ label: 'first' });
    await expect.poll(() => steps, { timeout: 10_000 }).toEqual(['start first']);
    await pausing.pause(true);
    await addWhilePaused('second');
    await pausing.resume(true);
    await waitForCounts(jobs, { completed: 2 });
    await pausing.pause();
    await addWhilePaused('third');
    await pausing.resume();
    await waitForCounts(jobs, { completed: 3 });
  },
};

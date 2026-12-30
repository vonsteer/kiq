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
      steps.push(`start ${job.name}`);
      await sleep(300);
      steps.push(`end ${job.name}`);
    });
    await jobs.add('first', {});
    await expect.poll(() => steps, { timeout: 10_000 }).toEqual(['start first']);
    await pausing.pause();
    await jobs.add('second', {});
    await sleep(500);
    observe('steps while paused', [...steps, pausing.isPaused()]);
    await pausing.resume();
    await waitForCounts(jobs, { completed: 2 });
    await jobs.pause();
    observe('queue is paused', await jobs.isPaused());
    await jobs.resume();
    observe('queue is still paused', await jobs.isPaused());
  },
};

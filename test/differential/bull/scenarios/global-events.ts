import { setTimeout as sleep } from 'node:timers/promises';
import { expect } from 'vitest';
import type { Scenario } from '../run-scenario.js';

const START_MS = 300;

export const globalEvents: Scenario = {
  name: 'global events in another process',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    const heard: string[] = [];
    jobs.on('global:active', (id: string, from: string) => heard.push(`active ${id} from ${from}`));
    jobs.on('global:progress', (id: string) => heard.push(`progress ${id}`));
    jobs.on('global:completed', (id: string) => heard.push(`completed ${id}`));
    jobs.on('global:failed', (id: string, error: string) => heard.push(`failed ${id} ${error}`));
    await jobs.isReady();
    await sleep(START_MS);

    await jobs.add({ label: 'good' }, { jobId: 'good' });
    await jobs.add({ label: 'bad' }, { jobId: 'bad', attempts: 2 });
    worker(async (job) => {
      if (job.data.label === 'bad') throw new Error('boom');
      await job.progress(50);
      return 'done';
    });
    await expect.poll(() => heard.at(-1), { timeout: 10_000 }).toMatch('failed bad');
    observe('heard', heard);
  },
};

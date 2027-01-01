import { setTimeout as sleep } from 'node:timers/promises';
import { expect } from 'vitest';
import type { Scenario } from '../run-scenario.js';

const START_MS = 300;

export const queueEvents: Scenario = {
  name: 'events in another process',
  async run({ queue, worker, queueEvents: listen, observe }) {
    const jobs = queue();
    const events = listen();
    const heard: string[] = [];
    events.on('active', ({ jobId, prev }) => heard.push(`active ${jobId} from ${prev}`));
    events.on('progress', ({ jobId }) => heard.push(`progress ${jobId}`));
    events.on('completed', ({ jobId, prev }) => heard.push(`completed ${jobId} from ${prev}`));
    events.on('failed', ({ jobId, failedReason, prev }) => {
      heard.push(`failed ${jobId} from ${prev} ${failedReason}`);
    });
    await events.waitUntilReady();
    await sleep(START_MS);

    await jobs.add('good', {}, { jobId: 'good' });
    await jobs.add('bad', {}, { jobId: 'bad', attempts: 2 });
    worker(async (job) => {
      if (job.name === 'bad') throw new Error('boom');
      await job.updateProgress(50);
      return 'done';
    });
    await expect.poll(() => heard.at(-1), { timeout: 10_000 }).toMatch('failed bad');
    observe('heard', heard);
  },
};

import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const delayed: Scenario = {
  name: 'delayed job',
  async run({ queue, worker, observe, time }) {
    const jobs = queue();
    worker(async (job) => time(`${job.name} waited`, Date.now() - job.timestamp));
    const later = await jobs.add('later', {}, { delay: 1_500 });
    await jobs.add('soon', {}, { delay: 700 });
    await jobs.add('now', {});
    observe('state after adding', await later.getState());
    await waitForCounts(jobs, { completed: 3 });
  },
};

import { setTimeout as sleep } from 'node:timers/promises';
import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const timeout: Scenario = {
  name: 'timeout',
  async run({ queue, worker }) {
    const jobs = queue();
    worker(async ({ data }) => {
      if (data.label === 'slow') await sleep(600);
      return 'in time';
    });
    await jobs.add({ label: 'slow' }, { timeout: 200, attempts: 2 });
    await jobs.add({ label: 'fast' }, { timeout: 200 });
    await waitForCounts(jobs, { completed: 1, failed: 1 });
  },
};

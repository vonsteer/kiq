import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const finalFailure: Scenario = {
  name: 'final failure',
  async run({ queue, worker }) {
    const jobs = queue();
    worker(async ({ data, attemptsMade }) => {
      throw new Error(`${data.label} failed after ${attemptsMade}`);
    });
    await jobs.add({ label: 'once' });
    await jobs.add({ label: 'twice' }, { attempts: 2 });
    await waitForCounts(jobs, { failed: 2 });
  },
};

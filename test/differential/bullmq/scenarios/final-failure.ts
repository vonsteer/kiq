import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const finalFailure: Scenario = {
  name: 'final failure',
  async run({ queue, worker }) {
    const jobs = queue();
    worker(async ({ name, attemptsMade }) => {
      throw new Error(`${name} failed after ${attemptsMade}`);
    });
    await jobs.add('once', {});
    await jobs.add('twice', {}, { attempts: 2 });
    await waitForCounts(jobs, { failed: 2 });
  },
};

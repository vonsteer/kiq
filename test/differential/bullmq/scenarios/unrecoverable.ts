import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const unrecoverable: Scenario = {
  name: 'UnrecoverableError',
  async run({ queue, worker, UnrecoverableError }) {
    const jobs = queue();
    worker(async () => {
      throw new UnrecoverableError('no use');
    });
    await jobs.add('doomed', {}, { attempts: 5, backoff: 100 });
    await waitForCounts(jobs, { failed: 1 });
  },
};

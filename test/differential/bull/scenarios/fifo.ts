import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const fifo: Scenario = {
  name: 'FIFO with concurrency 1',
  async run({ queue, worker }) {
    const jobs = queue();
    for (const label of ['a', 'b', 'c', 'd', 'e']) await jobs.add({ label });
    worker(async ({ data }) => `ran ${data.label}`);
    await waitForCounts(jobs, { completed: 5 });
  },
};

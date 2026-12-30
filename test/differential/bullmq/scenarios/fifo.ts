import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const fifo: Scenario = {
  name: 'FIFO with concurrency 1',
  async run({ queue, worker }) {
    const jobs = queue();
    for (const name of ['a', 'b', 'c', 'd', 'e']) await jobs.add(name, { size: name.charCodeAt(0) });
    worker(async ({ data }) => data.size * 2);
    await waitForCounts(jobs, { completed: 5 });
  },
};

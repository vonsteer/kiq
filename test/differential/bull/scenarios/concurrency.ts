import { setTimeout as sleep } from 'node:timers/promises';
import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const concurrency: Scenario = {
  name: 'concurrency 5 with 20 jobs',
  parallel: true,
  async run({ queue, worker, observe }) {
    const jobs = queue();
    await jobs.addBulk(Array.from({ length: 20 }, (_, index) => ({ data: { label: `job ${index}` } })));
    let running = 0;
    let most = 0;
    worker(
      async () => {
        running += 1;
        most = Math.max(most, running);
        await sleep(200);
        running -= 1;
      },
      { concurrency: 5 },
    );
    await waitForCounts(jobs, { completed: 20 });
    observe('most at once', most);
  },
};

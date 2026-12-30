import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const priority: Scenario = {
  name: 'priority order',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    const low = await jobs.add('low', {}, { priority: 10 });
    await jobs.add('high', {}, { priority: 1 });
    await jobs.add('none', {});
    await jobs.add('middle', {}, { priority: 5 });
    await jobs.add('high too', {}, { priority: 1 });
    observe('counts before', await jobs.getJobCounts('waiting', 'prioritized'));
    observe('state before', await low.getState());
    observe(
      'prioritized before',
      (await jobs.getJobs('prioritized', 0, -1, true)).map(({ name }) => name),
    );
    worker(async () => 'done');
    await waitForCounts(jobs, { completed: 5 });
  },
};

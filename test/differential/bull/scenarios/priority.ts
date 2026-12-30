import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const priority: Scenario = {
  name: 'priority order',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    const low = await jobs.add({ label: 'low' }, { priority: 10 });
    await jobs.add({ label: 'high' }, { priority: 1 });
    await jobs.add({ label: 'none' });
    await jobs.add({ label: 'middle' }, { priority: 5 });
    await jobs.add({ label: 'high too' }, { priority: 1 });
    observe('counts before', await jobs.getJobCounts());
    observe('state before', await low.getState());
    observe(
      'waiting before',
      (await jobs.getWaiting()).map(({ data }) => data.label),
    );
    worker(async () => 'done');
    await waitForCounts(jobs, { completed: 5 });
  },
};

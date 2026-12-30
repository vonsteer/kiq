import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const dedupe: Scenario = {
  name: 'jobId dedupe',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    await jobs.add('first', { from: 'first' }, { jobId: 'same' });
    const second = await jobs.add('while waiting', { from: 'second' }, { jobId: 'same' });
    observe('id of the second', second.id);
    observe('counts while waiting', await jobs.getJobCounts());
    worker(async ({ data }) => data.from);
    await waitForCounts(jobs, { completed: 1 });
    const third = await jobs.add('after completion', { from: 'third' }, { jobId: 'same' });
    observe('id of the third', third.id);
    await jobs.add('last', { from: 'last' });
    await waitForCounts(jobs, { completed: 2, waiting: 0 });
  },
};

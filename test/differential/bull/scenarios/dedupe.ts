import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const dedupe: Scenario = {
  name: 'jobId dedupe',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    await jobs.add({ label: 'first' }, { jobId: 'same' });
    const second = await jobs.add({ label: 'while waiting' }, { jobId: 'same' });
    observe('id of the second', second.id);
    observe('counts while waiting', await jobs.getJobCounts());
    worker(async ({ data }) => data.label);
    await waitForCounts(jobs, { completed: 1 });
    const third = await jobs.add({ label: 'after completion' }, { jobId: 'same' });
    observe('id of the third', third.id);
    await jobs.add({ label: 'last' });
    await waitForCounts(jobs, { completed: 2, waiting: 0 });
  },
};

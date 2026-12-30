import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const updateAndDiscard: Scenario = {
  name: 'new data for the next attempt, then no more attempts',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    const seen: string[] = [];
    worker(async (job) => {
      seen.push(job.data.label);
      await job.update({ label: `${job.data.label}+` });
      if (job.attemptsMade === 1) await job.discard();
      throw new Error(`attempt ${job.attemptsMade + 1}`);
    });
    await jobs.add({ label: 'job' }, { attempts: 5 });
    await waitForCounts(jobs, { failed: 1 });
    observe('seen', seen);
  },
};

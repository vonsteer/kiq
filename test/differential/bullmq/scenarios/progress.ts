import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const progress: Scenario = {
  name: 'progress that the next attempt reads',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    const seen: unknown[] = [];
    worker(async (job) => {
      seen.push([job.name, job.progress]);
      await job.updateProgress(job.attemptsMade + 1);
      await job.updateProgress({ step: job.attemptsMade + 1 });
      if (job.attemptsMade === 0) throw new Error('again');
      return 'done';
    });
    await jobs.add('job', {}, { attempts: 2 });
    await waitForCounts(jobs, { completed: 1 });
    observe('seen', seen);
    const [job] = await jobs.getCompleted();
    observe('stored', job?.progress);
  },
};

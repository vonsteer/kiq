import { recordGaps, waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const fixedBackoff: Scenario = {
  name: 'fixed backoff, success on the 3rd attempt',
  async run({ queue, worker, time }) {
    const jobs = queue();
    const startedAt: number[] = [];
    worker(async (job) => {
      startedAt.push(Date.now());
      if (startedAt.length < 3) throw new Error(`attempt ${startedAt.length}`);
      return job.attemptsMade;
    });
    await jobs.add({ label: 'flaky' }, { attempts: 3, backoff: { type: 'fixed', delay: 600 } });
    await waitForCounts(jobs, { completed: 1 });
    recordGaps({ time }, startedAt);
  },
};

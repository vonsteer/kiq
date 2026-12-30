import { recordGaps, waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const exponentialBackoff: Scenario = {
  name: 'exponential backoff',
  async run({ queue, worker, time }) {
    const jobs = queue();
    const startedAt: number[] = [];
    worker(async () => {
      startedAt.push(Date.now());
      throw new Error('always');
    });
    await jobs.add({ label: 'hopeless' }, { attempts: 4, backoff: { type: 'exponential', delay: 400 } });
    await waitForCounts(jobs, { failed: 1 });
    recordGaps({ time }, startedAt);
  },
};

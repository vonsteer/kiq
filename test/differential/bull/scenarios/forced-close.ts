import { expect } from 'vitest';
import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const forcedClose: Scenario = {
  name: 'forced close',
  async run({ queue, worker, time }) {
    const jobs = queue();
    const locks = { settings: { lockDuration: 1_500, stalledInterval: 1_000 } };
    let started = false;
    const closing = worker(() => {
      started = true;
      return new Promise(() => {});
    }, locks);
    await jobs.add({ label: 'interrupted' });
    await expect.poll(() => started, { timeout: 10_000 }).toBe(true);
    await closing.close(true);
    const closedAt = Date.now();
    worker(async () => {
      time('takeover', Date.now() - closedAt);
      return 'rescued';
    }, locks);
    await waitForCounts(jobs, { completed: 1 });
  },
};

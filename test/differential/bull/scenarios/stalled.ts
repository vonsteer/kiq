import { expect } from 'vitest';
import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const stalled: Scenario = {
  name: 'stalled job of a killed worker',
  async run({ queue, worker, kill, time }) {
    const jobs = queue();
    const locks = { settings: { lockDuration: 1_500, stalledInterval: 1_000 } };
    let started = false;
    const doomed = worker(() => {
      started = true;
      return new Promise(() => {});
    }, locks);
    await jobs.add({ label: 'orphan' });
    await expect.poll(() => started, { timeout: 10_000 }).toBe(true);
    kill(doomed);
    const killedAt = Date.now();
    worker(async () => {
      time('takeover', Date.now() - killedAt);
      return 'rescued';
    }, locks);
    await waitForCounts(jobs, { completed: 1 });
  },
};

import { expect } from 'vitest';
import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const removeByCount: Scenario = {
  name: 'removeOnComplete and removeOnFail as a count',
  async run({ queue, worker }) {
    const jobs = queue();
    const runs: string[] = [];
    const labels = ['good 1', 'good 2', 'bad 1', 'good 3', 'bad 2', 'good 4'];
    const opts = { removeOnComplete: 2, removeOnFail: { count: 1 } };
    await jobs.addBulk(labels.map((label) => ({ data: { label }, opts })));
    worker(async ({ data: { label } }) => {
      runs.push(label);
      if (label.startsWith('bad')) throw new Error(label);
    });
    await expect.poll(() => runs, { timeout: 20_000 }).toHaveLength(labels.length);
    await waitForCounts(jobs, { active: 0 });
  },
};

import { expect } from 'vitest';
import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const removeByCount: Scenario = {
  name: 'removeOnComplete and removeOnFail as a count',
  async run({ queue, worker }) {
    const jobs = queue();
    const runs: string[] = [];
    const names = ['good 1', 'good 2', 'bad 1', 'good 3', 'bad 2', 'good 4'];
    const opts = { removeOnComplete: 2, removeOnFail: { count: 1 } };
    await jobs.addBulk(names.map((name) => ({ name, data: {}, opts })));
    worker(async ({ name }) => {
      runs.push(name);
      if (name.startsWith('bad')) throw new Error(name);
    });
    await expect.poll(() => runs, { timeout: 20_000 }).toHaveLength(names.length);
    await waitForCounts(jobs, { active: 0 });
  },
};

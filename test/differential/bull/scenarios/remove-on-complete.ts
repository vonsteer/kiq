import { expect } from 'vitest';
import type { Scenario } from '../run-scenario.js';

export const removeOnComplete: Scenario = {
  name: 'removeOnComplete frees the jobId',
  async run({ queue, worker }) {
    const jobs = queue();
    const runs: string[] = [];
    worker(async ({ data }) => runs.push(data.label));
    for (const name of ['first', 'second']) {
      await jobs.add({ label: name }, { jobId: 'same', removeOnComplete: true });
      await expect.poll(() => runs, { timeout: 10_000 }).toContain(name);
      await expect.poll(() => jobs.getJob('same'), { timeout: 10_000 }).toBeNull();
    }
  },
};

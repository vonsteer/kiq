import type { JobStatus } from 'bull';
import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

const TYPES: JobStatus[] = ['completed', 'failed', 'delayed', 'waiting', 'active'];

export const mixedStates: Scenario = {
  name: 'getJobs and getJobCounts after a mixed run',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    const first = worker(async ({ data }) => {
      if (data.label.startsWith('bad')) throw new Error(data.label);
      return data.label;
    });
    for (const label of ['good 1', 'bad 1', 'good 2', 'bad 2', 'good 3']) await jobs.add({ label });
    await waitForCounts(jobs, { completed: 3, failed: 2 });
    await first.close();
    await jobs.add({ label: 'later' }, { delay: 120_000 });
    await jobs.add({ label: 'sooner' }, { delay: 60_000 });
    for (const label of ['waiting 1', 'waiting 2', 'waiting 3']) await jobs.add({ label });

    const labels = async (...args: Parameters<typeof jobs.getJobs>): Promise<string[]> =>
      (await jobs.getJobs(...args)).map(({ data }) => data.label);
    for (const type of TYPES) {
      observe(`${type}, newest first`, await labels([type]));
      observe(`${type}, oldest first`, await labels([type], 0, -1, true));
    }
    observe('two types, first two of each', await labels(['completed', 'waiting'], 0, 1, true));
    observe(
      'getWaiting',
      (await jobs.getWaiting()).map(({ data }) => data.label),
    );
    observe(
      'getDelayed',
      (await jobs.getDelayed()).map(({ data }) => data.label),
    );
    observe(
      'getCompleted',
      (await jobs.getCompleted()).map(({ data }) => data.label),
    );
    observe('count of some types', await jobs.getJobCountByTypes(['completed', 'failed']));
    observe('count', await jobs.count());
  },
};

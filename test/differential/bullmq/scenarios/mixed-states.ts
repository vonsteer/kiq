import type { JobType } from 'bullmq';
import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

const TYPES: JobType[] = ['completed', 'failed', 'delayed', 'waiting', 'active'];

export const mixedStates: Scenario = {
  name: 'getJobs and getJobCounts after a mixed run',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    const first = worker(async ({ name }) => {
      if (name.startsWith('bad')) throw new Error(name);
      return name;
    });
    for (const name of ['good 1', 'bad 1', 'good 2', 'bad 2', 'good 3']) await jobs.add(name, {});
    await waitForCounts(jobs, { completed: 3, failed: 2 });
    await first.close();
    await jobs.add('later', {}, { delay: 120_000 });
    await jobs.add('sooner', {}, { delay: 60_000 });
    for (const name of ['waiting 1', 'waiting 2', 'waiting 3']) await jobs.add(name, {});

    const names = async (...args: Parameters<typeof jobs.getJobs>): Promise<string[]> =>
      (await jobs.getJobs(...args)).map(({ name }) => name);
    for (const type of TYPES) {
      observe(`${type}, newest first`, await names([type]));
      observe(`${type}, oldest first`, await names([type], 0, -1, true));
    }
    observe('two types, first two of each', await names(['completed', 'waiting'], 0, 1, true));
    observe(
      'getWaiting',
      (await jobs.getWaiting()).map(({ name }) => name),
    );
    observe(
      'getDelayed',
      (await jobs.getDelayed()).map(({ name }) => name),
    );
    observe(
      'getCompleted',
      (await jobs.getCompleted()).map(({ name }) => name),
    );
    observe('some counts', await jobs.getJobCounts('completed', 'failed'));
    observe('count', await jobs.count());
  },
};

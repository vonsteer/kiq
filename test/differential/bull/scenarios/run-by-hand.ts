import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const runByHand: Scenario = {
  name: 'retry and promote by hand',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    const broken = worker(async () => {
      throw new Error('boom');
    });
    const failed = await jobs.add({ label: 'failed' }, { jobId: 'job-1', attempts: 2 });
    await waitForCounts(jobs, { failed: 1 });
    await broken.close();
    const delayed = await jobs.add({ label: 'delayed' }, { jobId: 'job-2', delay: 60_000 });
    const refusal = (run: Promise<void>): Promise<string> =>
      run.then(
        () => 'none',
        ({ message }) => message,
      );
    observe('retry of a delayed job', await refusal(delayed.retry()));
    observe('promote of a failed job', await refusal(failed.promote()));
    await failed.retry();
    await delayed.promote();
    observe('states', [await delayed.getState(), await failed.getState()]);
    worker(async ({ data }) => `ran ${data.label}`);
    await waitForCounts(jobs, { completed: 2 });
  },
};

import { sleepUntilOffset, waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const rateLimit: Scenario = {
  name: 'rate limit of 4 jobs per second',
  async run({ queue, worker, time }) {
    const jobs = queue();
    const names = Array.from({ length: 10 }, (_, index) => `job ${index}`);
    await jobs.addBulk(names.map((name) => ({ data: { label: name } })));
    await sleepUntilOffset({ everyMs: 1_000, offsetMs: 400 });
    let firstAt: number | undefined;
    worker(
      async ({ data }) => {
        firstAt ??= Date.now();
        time(data.label, Date.now() - firstAt);
      },
      { limiter: { max: 4, duration: 1_000 } },
    );
    await waitForCounts(jobs, { completed: 10 });
  },
};

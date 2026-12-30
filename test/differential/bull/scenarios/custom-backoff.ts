import { recordGaps, waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const customBackoff: Scenario = {
  name: 'custom backoff that gives up with -1',
  async run({ queue, worker, time }) {
    const jobs = queue();
    const startedAt: number[] = [];
    const waitFor = (attempt: number, type?: string, error?: Error): number => {
      if (type !== 'bank' || error?.message !== `attempt ${attempt}`) return 0;
      return attempt < 3 ? 600 : -1;
    };
    worker(
      async () => {
        startedAt.push(Date.now());
        throw new Error(`attempt ${startedAt.length}`);
      },
      { settings: { backoffStrategies: { bank: (attempt, error) => waitFor(attempt, 'bank', error) } } },
    );
    await jobs.add({ label: 'flaky' }, { attempts: 5, backoff: { type: 'bank' } });
    await waitForCounts(jobs, { failed: 1 });
    recordGaps({ time }, startedAt);
  },
};

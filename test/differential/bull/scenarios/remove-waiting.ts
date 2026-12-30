import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const removeWaiting: Scenario = {
  name: 'removing a waiting job',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    await jobs.add({ label: 'a' });
    const waiting = await jobs.add({ label: 'b' });
    await jobs.add({ label: 'c' });
    const postponed = await jobs.add({ label: 'postponed' }, { delay: 60_000 });
    await waiting.remove();
    await postponed.remove();
    observe('state once removed', await waiting.getState());
    observe('found once removed', await jobs.getJob(waiting.id));
    worker(async () => 'ran');
    await waitForCounts(jobs, { completed: 2 });
  },
};

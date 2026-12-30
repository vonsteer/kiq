import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const removeWaiting: Scenario = {
  name: 'removing a waiting job',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    const added = [];
    for (const name of ['a', 'b', 'c', 'd']) added.push(await jobs.add(name, {}));
    await jobs.add('postponed', {}, { jobId: 'postponed', delay: 60_000 });
    await added[1]?.remove();
    observe('removed by id', await jobs.remove(added[2]?.id ?? ''));
    observe('removed again', await jobs.remove(added[2]?.id ?? ''));
    observe('delayed job removed', await jobs.remove('postponed'));
    observe('state once removed', await added[1]?.getState());
    worker(async () => 'ran');
    await waitForCounts(jobs, { completed: 2 });
  },
};

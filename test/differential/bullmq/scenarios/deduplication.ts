import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

export const deduplication: Scenario = {
  name: 'deduplication by id',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    const names = new Map<string, string>();
    async function add(name: string, opts: { id: string; ttl?: number }): Promise<void> {
      const { id = '', deduplicationId } = await jobs.add(name, { name }, { deduplication: opts });
      if (!names.has(id)) names.set(id, name);
      observe(`add ${name}`, { made: names.get(id), deduplicationId });
    }

    await add('a1', { id: 'a' });
    await add('a2', { id: 'a' });
    await add('timed 1', { id: 'timed', ttl: 60_000 });
    await add('removed', { id: 'removed', ttl: 60_000 });
    observe('removes', await jobs.remove([...names].find(([, name]) => name === 'removed')?.[0] ?? ''));
    await add('after remove', { id: 'removed' });

    const held = Promise.withResolvers<void>();
    const running = worker(async ({ name, data }) => {
      if (name === 'fails') throw new Error('boom');
      if (name === 'a1') await held.promise;
      return data;
    });
    await waitForCounts(jobs, { active: 1 });
    await add('a3', { id: 'a' });
    held.resolve();
    await waitForCounts(jobs, { completed: 3, active: 0 });
    await add('timed 2', { id: 'timed', ttl: 60_000 });
    await add('fails', { id: 'a' });
    await waitForCounts(jobs, { failed: 1 });
    await add('a4', { id: 'a' });
    await waitForCounts(jobs, { completed: 4, active: 0 });
    await running.close();
  },
};

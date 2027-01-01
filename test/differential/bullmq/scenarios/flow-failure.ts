import { expect } from 'vitest';
import type { Scenario } from '../run-scenario.js';

export const flowFailure: Scenario = {
  name: 'flow with a child that fails',
  async run({ queue, worker, flowProducer }) {
    const queueName = queue().name;
    const children = ['bad', 'good'].map((name) => ({ name, queueName, opts: { jobId: name } }));
    const added = await flowProducer().add({ name: 'parent', queueName, children });
    worker(async ({ name }) => {
      if (name === 'bad') throw new Error('boom');
    });
    const states = () => Promise.all(added.children?.map(({ job }) => job.getState()) ?? []);
    await expect.poll(states, { timeout: 20_000 }).toEqual(['failed', 'completed']);
  },
};

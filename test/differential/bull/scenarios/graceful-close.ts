import { setTimeout as sleep } from 'node:timers/promises';
import { expect } from 'vitest';
import type { Scenario } from '../run-scenario.js';

export const gracefulClose: Scenario = {
  name: 'graceful close',
  async run({ queue, worker, observe }) {
    const jobs = queue();
    await jobs.addBulk(['running', 'waiting', 'waiting too'].map((name) => ({ data: { label: name } })));
    const steps: string[] = [];
    const closing = worker(async () => {
      steps.push('started');
      await sleep(500);
      steps.push('finished');
    });
    await expect.poll(() => steps, { timeout: 10_000 }).toEqual(['started']);
    await closing.close();
    observe('steps when closed', [...steps]);
  },
};

import type { Job } from 'bullmq';
import { waitForCounts } from '../../trace.js';
import type { Scenario } from '../run-scenario.js';

const nameOf = (key: string): string | undefined => key.split(':').at(-1);

/** The keys of children have the prefix and the queue in them, which differ per run. */
async function valuesOf(job: Job): Promise<object> {
  const entries = Object.entries(await job.getChildrenValues()).map(([key, value]) => [nameOf(key), value]);
  return Object.fromEntries(entries.toSorted());
}

export const flow: Scenario = {
  name: 'flow with children and grandchildren',
  async run({ queue, worker, flowProducer, observe }) {
    const jobs = queue();
    const queueName = jobs.name;
    const child = (name: string, delay = 0) => ({ name, queueName, opts: { jobId: name, delay } });
    const middle = {
      name: 'middle',
      queueName,
      opts: { jobId: 'middle' },
      children: [child('a'), child('b')],
    };
    const top = { name: 'top', queueName, opts: { jobId: 'top' }, children: [middle, child('late', 500)] };
    const { job, children } = await flowProducer().add(top);
    observe(
      'children added',
      children?.map((node) => node.job.name),
    );
    observe('state', await job.getState());
    observe('waiting for children', (await jobs.getWaitingChildren()).map(({ name }) => name).toSorted());
    observe(
      'delayed',
      (await jobs.getDelayed()).map(({ name }) => name),
    );
    observe('counts at first', await jobs.getJobCounts());
    const { processed, unprocessed = [] } = await job.getDependencies();
    observe('dependencies', { processed, unprocessed: unprocessed.map(nameOf).toSorted() });
    worker(async (current) => ({ ran: current.name, children: await valuesOf(current) }));
    await waitForCounts(jobs, { completed: 5 });
  },
};

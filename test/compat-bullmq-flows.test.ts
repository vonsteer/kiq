import { FlowProducer as BullFlowProducer } from 'bullmq';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { FlowProducer, type Job, Queue, Worker } from '../src/compat/bullmq/index.js';
import type { Kiq } from '../src/kiq.js';
import { advance, testKiq } from './helpers.js';

const unsupported = (option: string) =>
  expect.objectContaining({
    code: 'KIQ_UNSUPPORTED',
    message: `${option} is not supported by @vonsteer/kiq/bullmq`,
  });

let kiq: Kiq;
let flows: FlowProducer;
let queue: Queue;
const workers: Worker[] = [];

beforeEach(() => {
  vi.useFakeTimers();
  kiq = testKiq();
  flows = new FlowProducer({ kiq });
  queue = new Queue('q', { kiq });
});
afterEach(async () => {
  const closed = Promise.all(workers.splice(0).map((worker) => worker.close(true)));
  await advance(0);
  await closed;
  vi.useRealTimers();
});

function startWorker(name: string, processor: (job: Job) => Promise<unknown>): void {
  workers.push(new Worker(name, processor, { kiq }));
}

const render = { name: 'render', queueName: 'steps', data: 2, opts: { jobId: 'render' } };
const upload = { name: 'upload', queueName: 'steps', opts: { jobId: 'upload', delay: 500, backoff: 10 } };
const report = {
  ...{ name: 'report', queueName: 'q', data: { to: 'ada' }, prefix: 'p' },
  children: [render, upload],
};

it('runs a parent after its children, with their values', async () => {
  const { job, children } = await flows.add(report);
  expect(job).toMatchObject({ name: 'report', data: { to: 'ada' }, queueName: 'q', opts: { attempts: 0 } });
  expect(children?.map((child) => child.job.id)).toEqual(['render', 'upload']);
  expect(children?.[1]?.job.opts).toMatchObject({ delay: 500, backoff: { type: 'fixed', delay: 10 } });
  expect(children?.[1]).not.toHaveProperty('children');

  startWorker('steps', async (child) => child.data);
  await advance(100);
  const processed = { 'bull:steps:render': 2 };
  expect(await job.getDependencies()).toEqual({ processed, unprocessed: ['bull:steps:upload'] });
  startWorker('q', (parent) => parent.getChildrenValues());
  await advance(1_000);
  const values = { ...processed, 'bull:steps:upload': {} };
  expect(await queue.getJob(job.id)).toMatchObject({ returnvalue: values });
  expect(await children?.[0]?.job.getDependencies()).toEqual({ processed: {}, unprocessed: [] });
  expect(await children?.[0]?.job.getChildrenValues()).toEqual({});
});

it('shows a job that waits for its children apart from the delayed ones', async () => {
  const later = await queue.add('later', 1, { delay: 60_000 });
  const { job } = await flows.add(report);
  expect([await job.getState(), await later.getState()]).toEqual(['waiting-children', 'delayed']);
  expect([await job.isWaitingChildren(), await job.isDelayed()]).toEqual([true, false]);
  expect((await queue.getWaitingChildren()).map(({ id }) => id)).toEqual([job.id]);
  expect((await queue.getDelayed()).map(({ id }) => id)).toEqual([later.id]);
  expect(await queue.getJobCounts('delayed', 'waiting-children')).toEqual({
    delayed: 2,
    'waiting-children': 0,
  });
  await expect(job.promote()).rejects.toThrow('is not in the delayed state');
});

it('checks every job of a list of flows before it adds the first', async () => {
  const lifo = { ...render, opts: { lifo: true } };
  const refused = (flow: object) => Reflect.apply(flows.addBulk, flows, [[report, flow]]);
  await expect(refused({ ...report, children: [lifo] })).rejects.toEqual(unsupported('lifo'));
  const ignoring = { ...render, opts: { ignoreDependencyOnFailure: true } };
  await expect(refused(ignoring)).rejects.toEqual(unsupported('ignoreDependencyOnFailure'));
  await expect(refused({ ...report, extra: 1 })).rejects.toEqual(unsupported('extra'));
  await expect(refused({ ...render, queueName: 'a:b' })).rejects.toThrow('Queue name cannot contain :');
  await expect(flows.add(report, { queuesOptions: {} })).rejects.toEqual(unsupported('queuesOptions'));
  expect(await queue.count()).toBe(0);

  const added = await flows.addBulk([report, { name: 'alone', queueName: 'q' }]);
  expect(added.map(({ job }) => job.name)).toEqual(['report', 'alone']);
  expect(await queue.count()).toBe(2);
});

it('needs a kiq, and refuses the methods it does not have', async () => {
  expect(() => Reflect.construct(FlowProducer, [{ connection: {} }])).toThrow('pass { kiq:');
  expect(() => new FlowProducer({ kiq, prefix: 'p', skipVersionCheck: true })).not.toThrow();
  const telemetry = { kiq, telemetry: {} };
  expect(() => new FlowProducer(telemetry)).toThrow(unsupported('telemetry'));
  const methods = Object.getOwnPropertyDescriptors(BullFlowProducer.prototype);
  for (const name of ['add', 'addBulk', 'getFlow', 'getBackend', 'waitUntilReady', 'close', 'disconnect']) {
    expect(methods).toHaveProperty(name);
    expect(Reflect.get(flows, name)).toBeTypeOf('function');
  }
  expect(() => flows.getFlow({ id: 'a', queueName: 'q' })).toThrow(unsupported('getFlow'));
  expect(() => flows.on('error', () => {})).not.toThrow();
  const { job } = await flows.add(report);
  await expect(job.getDependencies({ processed: {} })).rejects.toEqual(unsupported('processed'));
  await flows.waitUntilReady();
  await flows.close();
});

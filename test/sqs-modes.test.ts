import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import { DeleteCommand, DynamoDBDocumentClient, GetCommand } from '@aws-sdk/lib-dynamodb';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { dynamoTracking, ttlAttribute } from '../src/backends/sqs/dynamodb.js';
import { type SqsBackendOptions, sqsBackend } from '../src/backends/sqs/index.js';
import { AFTER_CHILDREN, refKey } from '../src/children.js';
import { Queue as BullQueue } from '../src/compat/bull/index.js';
import { Queue as BullMqQueue } from '../src/compat/bullmq/index.js';
import { createKiq, type Kiq } from '../src/kiq.js';
import type { Backend, Lease, NewJob } from '../src/types.js';
import { claimJobs, newJob } from './conformance.js';
import { aws, isRealAws } from './env.js';
import { type AwsSetup, createSqsClient, setUpAws } from './sqs-setup.js';

const LEASE_MS = 30_000;
/** Requests to real AWS take longer than to the emulator. */
const MAX_LATE_MS = isRealAws ? 1_000 : 400;
let setup: AwsSetup;
const opened: Backend[] = [];

beforeAll(async () => {
  setup = await setUpAws();
});
afterEach(() => void vi.restoreAllMocks());
afterAll(async () => {
  await Promise.all(opened.map((backend) => backend.close()));
  await setup.close();
});

function open(options: Partial<SqsBackendOptions> = {}): Backend {
  const backend = sqsBackend({ ...setup.options, ...options });
  opened.push(backend);
  return backend;
}

function openLight(options: Partial<SqsBackendOptions> = {}): Backend {
  const { tracking: _, ...light } = { ...setup.options, ...options };
  const backend = sqsBackend(light);
  opened.push(backend);
  return backend;
}

async function makeQueue(): Promise<string> {
  const queue = `q-${randomUUID()}`;
  await setup.createQueue(queue);
  return queue;
}

async function claimOne(args: { backend: Backend; queue: string; leaseMs?: number }): Promise<Lease> {
  const [lease] = await claimJobs({ ...args, count: 1 });
  if (!lease) throw new Error('nothing was claimed');
  return lease;
}

type Breaks = (request: { command: string; input: string }) => boolean;

/** Counts requests, and lets a test break some of them. */
function createSpy(breaks: Breaks): {
  record(command: unknown, input: object): void;
  count(command: string): number;
} {
  const commands: string[] = [];
  return {
    record(name, input) {
      const command = String(name);
      commands.push(command);
      if (breaks({ command, input: JSON.stringify(input) })) throw new Error(`${command} failed`);
    },
    count: (command) => commands.filter((name) => name === command).length,
  };
}

function spyOnSqs(breaks: Breaks = () => false): { client: SQSClient; count(command: string): number } {
  const client = createSqsClient();
  const spy = createSpy(breaks);
  client.middlewareStack.add(
    (next, context) => async (args) => {
      spy.record(context['commandName'], args.input);
      return next(args);
    },
    { step: 'initialize' },
  );
  return { client, count: spy.count };
}

function dynamoFailingOn(breaks: Breaks): DynamoDBClient {
  const client = new DynamoDBClient(aws);
  const spy = createSpy(breaks);
  client.middlewareStack.add(
    (next, context) => async (args) => {
      spy.record(context['commandName'], args.input);
      return next(args);
    },
    { step: 'initialize' },
  );
  return client;
}

/** Sends jobs in the group that the previous version of kiq gave them. */
function sqsWithOldGroups(): SQSClient {
  const client = createSqsClient();
  client.middlewareStack.add(
    (next) => (args) => {
      const { Entries = [] } = args.input as { Entries?: { MessageGroupId?: string }[] };
      for (const entry of Entries) if (entry.MessageGroupId) entry.MessageGroupId = 'old-group';
      return next(args);
    },
    { step: 'initialize' },
  );
  return client;
}

/** Holds a request back until the returned promise resolves. */
function dynamoWaiting(waitFor: (command: string) => Promise<void> | undefined): DynamoDBClient {
  const client = new DynamoDBClient(aws);
  client.middlewareStack.add(
    (next, context) => async (args) => {
      await waitFor(String(context['commandName']));
      return next(args);
    },
    { step: 'initialize' },
  );
  return client;
}

const jobsIn = (queue: string): Promise<number> => setup.messagesIn(setup.options.jobsUrl(queue, 0));

describe('a light queue', () => {
  it('takes changes along to the next attempt and to the row of a failed job', async () => {
    const queue = await makeQueue();
    const backend = open({ tracking: dynamoTracking({ ...setup.tracking, except: [queue] }) });
    await backend.add(newJob({ queue, data: { page: 1 }, opts: { attempts: 2 } }));
    const changed = { data: { page: 2 }, progress: [1, 'é'] };
    const first = await claimOne({ backend, queue });
    expect(await backend.update({ lease: first, change: { data: changed.data } })).toBe(true);
    Object.assign(first.job.data ?? {}, changed.data);
    first.job.progress = changed.progress;
    await backend.retry({ lease: first, error: 'boom', runAt: Date.now() });
    expect(await backend.update({ lease: first, change: { progress: 'late' } })).toBe(false);

    const second = await claimOne({ backend, queue });
    expect(second.job).toMatchObject({ ...changed, attemptsMade: 2, stalledCount: 0, lastError: 'boom' });
    await backend.fail({ lease: second, error: 'boom' });
    expect(await backend.list({ queue, state: 'failed', limit: 1 })).toMatchObject([changed]);
  });

  it('runs, retries and finishes a job without DynamoDB', async () => {
    const queue = await makeQueue();
    const backend = openLight();
    const job = newJob({ queue, data: { to: 'ada' }, opts: { attempts: 3 } });
    expect(await backend.add(job)).toEqual({ id: job.id, created: true });

    const first = await claimOne({ backend, queue });
    expect(first).toMatchObject({
      stalled: false,
      job: { ...job, state: 'active', attemptsMade: 1, stalledCount: 0 },
    });
    const runAt = Date.now() + 1_200;
    expect(await backend.retry({ lease: first, error: 'boom', runAt })).toBe(true);

    const second = await claimOne({ backend, queue });
    expect(Date.now()).toBeGreaterThanOrEqual(runAt);
    expect(second).toMatchObject({ stalled: false, job: { attemptsMade: 2, stalledCount: 0 } });
    expect(second.job).not.toHaveProperty('lastError');
    expect(await backend.release({ lease: second })).toBe(true);

    const third = await claimOne({ backend, queue });
    expect(third).toMatchObject({ stalled: false, job: { attemptsMade: 2, stalledCount: 0 } });
    expect(await backend.complete({ lease: third, result: 1 })).toBe(true);
    expect(await backend.complete({ lease: third, result: 1 })).toBe(false);
    await expect.poll(() => jobsIn(queue)).toBe(0);
  });

  it('tells that a worker died, and refuses the worker that comes back', async () => {
    const queue = await makeQueue();
    const backend = openLight();
    await backend.add(newJob({ queue }));
    const lost = await claimOne({ backend, queue, leaseMs: 1_000 });
    const other = openLight();
    const lease = await claimOne({ backend: other, queue });
    expect(lease).toMatchObject({ stalled: true, job: { attemptsMade: 2, stalledCount: 1 } });
    expect(await backend.extend({ lease: lost, leaseMs: LEASE_MS })).toBe(false);
    expect(await backend.complete({ lease: lost, result: 1 })).toBe(false);
    expect(await backend.fail({ lease: lost, error: 'x' })).toBe(false);
    expect(await other.extend({ lease, leaseMs: LEASE_MS })).toBe(true);
    expect(await other.complete({ lease, result: 1 })).toBe(true);
  });

  it('fails a job at once after a crash with maxStalledCount 0', async () => {
    const queue = await makeQueue();
    const job = newJob({ queue });
    const dead = openLight();
    await dead.add(job);
    await claimOne({ backend: dead, queue, leaseMs: 1_000 });
    const kiq = createKiq({ backend: openLight() });
    const handler = vi.fn();
    const worker = kiq.worker({ queues: [queue], concurrency: 1, maxStalledCount: 0, handler });
    const failed: string[] = [];
    worker.on('failed', ({ id }) => failed.push(id));
    await worker.start();
    await expect.poll(() => failed, { timeout: 10_000 }).toEqual([job.id]);
    await worker.close();
    expect(handler).not.toHaveBeenCalled();
  });

  it('drops a second job with the same id, also when both were delayed', async () => {
    const queue = await makeQueue();
    const backend = openLight();
    const [first, second] = [openLight(), openLight()];
    const slot = newJob({ queue, id: 'slot', opts: { delay: 1_500 } });
    await Promise.all([first.add(slot), second.add(slot), backend.add(newJob({ queue, id: 'now' }))]);
    await backend.add(newJob({ queue, id: 'now' }));
    const leases = await claimJobs({ backend, queue, count: 2 });
    expect(leases.map(({ job }) => job.id)).toEqual(['now', 'slot']);
    await Promise.all(leases.map((lease) => backend.complete({ lease, result: null })));
    await expect.poll(() => setup.messagesIn(setup.options.delaysUrl), { timeout: 5_000 }).toBe(0);
    expect(await backend.claim({ queue, max: 5, leaseMs: LEASE_MS })).toEqual([]);
  });

  it('keeps failed jobs in the table, and refuses what it can not tell', async () => {
    const queue = await makeQueue();
    const { tracking } = setup;
    const backend = open({ tracking: dynamoTracking({ ...tracking, except: [queue] }) });
    const job = newJob({ queue });
    await backend.add(job);
    await backend.fail({ lease: await claimOne({ backend, queue }), error: 'boom' });
    expect(await backend.list({ queue, state: 'failed', limit: 5 })).toMatchObject([
      { id: job.id, data: job.data, state: 'failed', error: 'boom', attemptsMade: 1 },
    ]);
    const unsupported = { code: 'KIQ_UNSUPPORTED' };
    await expect(backend.get(job)).rejects.toMatchObject(unsupported);
    await expect(backend.remove(job)).rejects.toMatchObject(unsupported);
    const deduplicated = newJob({ queue, opts: { deduplication: { id: 'x' } } });
    await expect(backend.add(deduplicated)).rejects.toMatchObject(unsupported);
    await expect(backend.counts({ queue })).rejects.toMatchObject(unsupported);
    await expect(backend.list({ queue, state: 'waiting', limit: 5 })).rejects.toMatchObject(unsupported);
    const alone = openLight();
    await expect(alone.list({ queue, state: 'failed', limit: 5 })).rejects.toMatchObject(unsupported);
    await expect(alone.rateLimit({ key: queue, max: 1, windowMs: 1_000 })).rejects.toMatchObject(unsupported);
    await expect(alone.setPaused({ queue, paused: true })).rejects.toMatchObject(unsupported);
    expect(await alone.pausedQueues()).toEqual([]);
  });

  it('runs a failed job of the table again, and only once', async () => {
    const queue = await makeQueue();
    const backend = open({ tracking: dynamoTracking({ ...setup.tracking, except: [queue] }) });
    const job = newJob({ queue, data: 'a', opts: { attempts: 2 } });
    await backend.add(job);
    expect(await backend.runNow(job)).toBe(false);
    await backend.fail({ lease: await claimOne({ backend, queue }), error: 'boom' });
    const both = await Promise.all([backend.runNow(job), backend.runNow(job)]);
    expect(both.toSorted()).toEqual([false, true]);
    expect(await backend.list({ queue, state: 'failed', limit: 1 })).toEqual([]);
    const lease = await claimOne({ backend, queue });
    expect(lease.job).toMatchObject({ data: 'a', attemptsMade: 1, stalledCount: 0 });
    expect(lease.job).not.toHaveProperty('lastError');
    await backend.complete({ lease, result: 1 });
    expect(await jobsIn(queue)).toBe(0);
    await expect(openLight().runNow(job)).rejects.toMatchObject({ code: 'KIQ_UNSUPPORTED' });
  });

  it('puts jobs that are added together in one request', async () => {
    const queue = await makeQueue();
    const { client, count } = spyOnSqs();
    const backend = openLight({ client });
    await Promise.all(Array.from({ length: 20 }, () => backend.add(newJob({ queue }))));
    expect(count('SendMessageBatchCommand')).toBe(2);
    const leases = await claimJobs({ backend, queue, count: 20 });
    await Promise.all(leases.map((lease) => backend.complete({ lease, result: null })));
    expect(count('DeleteMessageBatchCommand')).toBe(2);
    const big = { data: 'x'.repeat(340_000) };
    await Promise.all(Array.from({ length: 4 }, () => backend.add(newJob({ queue, ...big }))));
    expect(count('SendMessageBatchCommand')).toBe(4);
  });

  it('completes nothing when the message can not be deleted', async () => {
    const queue = await makeQueue();
    const { client } = spyOnSqs(({ command }) => command === 'DeleteMessageBatchCommand');
    const backend = openLight({ client });
    await backend.add(newJob({ queue }));
    expect(await backend.complete({ lease: await claimOne({ backend, queue }), result: 1 })).toBe(false);
    await expect(backend.claim({ queue, max: 1, leaseMs: LEASE_MS })).rejects.toThrow('failed');
  });

  it('sends again what SQS throttled in a batch, and only that', async () => {
    const queue = await makeQueue();
    const client = createSqsClient();
    const sizes: number[] = [];
    client.middlewareStack.add(
      (next, context) => async (args) => {
        if (context['commandName'] !== 'SendMessageBatchCommand') return next(args);
        const { Entries } = JSON.parse(JSON.stringify(args.input));
        sizes.push(Entries.length);
        if (sizes.length > 1) return next(args);
        const Failed = [{ Id: '1', Code: 'RequestThrottled', Message: 'slow down', SenderFault: false }];
        return { response: {}, output: { $metadata: {}, Failed } };
      },
      { step: 'initialize' },
    );
    const backend = openLight({ client });
    await Promise.all(['a', 'b', 'c'].map((id) => backend.add(newJob({ queue, id }))));
    expect(sizes).toEqual([3, 1]);
    expect(await claimOne({ backend, queue })).toMatchObject({ job: { id: 'b' } });
  });

  it('rejects a job that SQS refuses', async () => {
    const queue = await makeQueue();
    const { client } = setup.options;
    const refusing = createSqsClient();
    refusing.middlewareStack.add(
      () => async () => ({
        response: {},
        output: { $metadata: {}, Failed: [{ Id: '0', Code: 'Refused', Message: 'no', SenderFault: true }] },
      }),
      { step: 'initialize' },
    );
    const [bad, good] = [openLight({ client: refusing }), openLight({ client })];
    await expect(bad.add(newJob({ queue }))).rejects.toThrow('SQS refused a message: Refused no');
    await expect(good.add(newJob({ queue }))).resolves.toMatchObject({ created: true });
  });
});

describe('a retry', () => {
  const HOUR_MS = 3_600_000;
  const opts = { attempts: 3 };
  const isHide: Breaks = ({ command }) => command === 'ChangeMessageVisibilityBatchCommand';

  /** The attempts that a job used, and its crashes. */
  const attemptOf = ({ stalled, job }: Lease): unknown[] => [stalled, job.attemptsMade, job.stalledCount];

  async function expectNothingLeft({ backend, queue }: { backend: Backend; queue: string }): Promise<void> {
    await expect
      .poll(async () => [await backend.claim({ queue, max: 1, leaseMs: LEASE_MS }), await jobsIn(queue)], {
        timeout: 10_000,
      })
      .toEqual([[], 0]);
  }

  describe.each([
    ['tracked', open],
    ['light', openLight],
  ])('of a %s job', (_, openBackend) => {
    it.each([400, 1_500, 2_000])('waits %i ms in SQS, with nothing sent or deleted', async (backoff) => {
      const queue = await makeQueue();
      const { client, count } = spyOnSqs();
      const backend = openBackend({ client });
      await backend.add(newJob({ queue, opts }));
      const first = await claimOne({ backend, queue });
      const runAt = Date.now() + backoff;
      expect(await backend.retry({ lease: first, error: 'boom', runAt })).toBe(true);
      expect(await backend.extend({ lease: first, leaseMs: LEASE_MS })).toBe(false);

      const second = await claimOne({ backend: openBackend(), queue });
      const lateMs = Date.now() - runAt;
      expect(lateMs).toBeGreaterThanOrEqual(0);
      expect(lateMs).toBeLessThan(MAX_LATE_MS);
      expect(attemptOf(second)).toEqual([false, 2, 0]);
      expect(count('SendMessageBatchCommand')).toBe(1);
      expect(count('DeleteMessageBatchCommand')).toBe(0);
    });

    it('stays hidden when the worker closes', async () => {
      const queue = await makeQueue();
      const kiq = createKiq({ backend: openBackend() });
      const handler = async (): Promise<void> => {
        throw new Error('boom');
      };
      const worker = kiq.worker({ queues: [queue], concurrency: 1, handler });
      const retrying = new Promise((resolve) => void worker.on('retrying', resolve));
      await openBackend().add(newJob({ queue, opts: { ...opts, backoff: { type: 'fixed', delay: 2_000 } } }));
      await worker.start();
      await retrying;
      const failedAt = Date.now();
      await worker.close();
      const lease = await claimOne({ backend: openBackend(), queue });
      expect(Date.now() - failedAt).toBeGreaterThan(1_900);
      expect(attemptOf(lease)).toEqual([false, 2, 0]);
    });

    it('is not put off by a heartbeat that is still on its way', async () => {
      const queue = await makeQueue();
      const client = createSqsClient();
      let slowMs = 300;
      client.middlewareStack.add(
        (next, context) => async (args) => {
          if (isHide({ command: String(context['commandName']), input: '' })) {
            const ms = slowMs;
            slowMs = 0;
            await sleep(ms);
          }
          return next(args);
        },
        { step: 'initialize' },
      );
      const backend = openBackend({ client });
      await backend.add(newJob({ queue, opts }));
      const lease = await claimOne({ backend, queue });
      const extended = backend.extend({ lease, leaseMs: LEASE_MS });
      await sleep(50);
      const runAt = Date.now() + 1_000;
      await backend.retry({ lease, error: 'boom', runAt });
      await extended;
      await claimOne({ backend, queue });
      expect(Date.now() - runAt).toBeLessThan(1_000);
    });

    it('is sent again when it is over 12 hours away', async () => {
      const queue = await makeQueue();
      const { client, count } = spyOnSqs();
      const backend = openBackend({ client });
      const hidden = newJob({ queue, opts });
      const sent = newJob({ queue, opts });
      await Promise.all([backend.add(hidden), backend.add(sent)]);
      const leases = await claimJobs({ backend, queue, count: 2 });
      for (const lease of leases) {
        const hours = lease.job.id === sent.id ? 13 : 11;
        const runAt = Date.now() + hours * HOUR_MS;
        expect(await backend.retry({ lease, error: 'boom', runAt })).toBe(true);
      }
      expect(count('SendMessageBatchCommand')).toBe(2);
      await expect.poll(() => jobsIn(queue)).toBe(1);
    });

    it.skipIf(isRealAws)(
      'is sent again before SQS deletes the old message, and keeps its attempts',
      async () => {
        const queue = await makeQueue();
        const { client, count } = spyOnSqs();
        const backend = openBackend({ client });
        await backend.add(newJob({ queue, opts }));
        const { now } = Date;
        vi.spyOn(Date, 'now').mockImplementation(() => now() + 8 * 24 * HOUR_MS);
        const first = await claimOne({ backend, queue });
        await backend.retry({ lease: first, error: 'boom', runAt: Date.now() });
        expect(count('SendMessageBatchCommand')).toBe(2);
        const second = await claimOne({ backend, queue });
        expect(attemptOf(second)).toEqual([false, 2, 0]);
        expect(second.job).toMatchObject({ lastError: 'boom' });
        await backend.complete({ lease: second, result: 1 });
        await expectNothingLeft({ backend, queue });
      },
    );
  });

  it.each([
    [1_500, MAX_LATE_MS],
    [2_600, 1_250],
  ])('of a tracked job waits %i ms, also when it could not be hidden', async (backoff, maxLateMs) => {
    const queue = await makeQueue();
    const dead = open({ client: spyOnSqs(isHide).client });
    await dead.add(newJob({ queue, opts }));
    const first = await claimOne({ backend: dead, queue, leaseMs: 1_000 });
    const runAt = Date.now() + backoff;
    expect(await dead.retry({ lease: first, error: 'boom', runAt })).toBe(true);
    await expect(dead.claim({ queue, max: 1, leaseMs: 1_000 })).rejects.toThrow('failed');

    const second = await claimOne({ backend: open(), queue });
    const lateMs = Date.now() - runAt;
    expect(lateMs).toBeGreaterThanOrEqual(0);
    expect(lateMs).toBeLessThan(maxLateMs);
    expect(attemptOf(second)).toEqual([false, 2, 0]);
  });

  it('of a light job runs when the lease ends, if it could not be hidden', async () => {
    const queue = await makeQueue();
    const dead = openLight({ client: spyOnSqs(isHide).client });
    await dead.add(newJob({ queue, opts }));
    const lease = await claimOne({ backend: dead, queue, leaseMs: 1_000 });
    expect(await dead.retry({ lease, error: 'boom', runAt: Date.now() + HOUR_MS })).toBe(true);
    expect(attemptOf(await claimOne({ backend: openLight(), queue }))).toEqual([false, 2, 0]);
  });

  it('of a tracked job does not hold up the same job when a user runs it now or adds it again', async () => {
    const queue = await makeQueue();
    const backend = open();
    const jobs = ['run', 'replace'].map((id) => newJob({ queue, id, opts: { ...opts, jobId: id } }));
    const [toRun, toReplace] = jobs;
    if (!toRun || !toReplace) throw new Error('no jobs');
    await Promise.all(jobs.map((job) => backend.add(job)));
    const runAt = Date.now() + 5_000;
    for (const lease of await claimJobs({ backend, queue, count: 2 }))
      await backend.retry({ lease, error: 'boom', runAt });

    expect(await backend.runNow(toRun)).toBe(true);
    expect(await backend.remove(toReplace)).toBe(true);
    expect(await backend.add({ ...toReplace, data: 'new' })).toMatchObject({ created: true });
    const leases = await claimJobs({ backend, queue, count: 2 });
    expect(Date.now()).toBeLessThan(runAt - 2_000);
    const byId = Object.fromEntries(leases.map((lease) => [lease.job.id, lease]));
    expect(byId).toMatchObject({
      run: { stalled: false, job: { attemptsMade: 2 } },
      replace: { stalled: false, job: { attemptsMade: 1, data: 'new' } },
    });
    await Promise.all(leases.map((lease) => backend.complete({ lease, result: 1 })));
    expect(await jobsIn(queue)).toBeGreaterThan(0);
    await expectNothingLeft({ backend, queue });
    expect(await backend.get(toReplace)).toMatchObject({ state: 'completed', data: 'new', result: 1 });
  });

  it('of a light job counts a crash as an attempt, and as a stall only after the last one', async () => {
    const queue = await makeQueue();
    await openLight().add(newJob({ queue, opts: { attempts: 2 } }));
    const attempts: unknown[] = [];
    for (let attempt = 1; attempt <= 3; attempt++)
      attempts.push(attemptOf(await claimOne({ backend: openLight(), queue, leaseMs: 1_000 })));
    expect(attempts).toEqual([
      [false, 1, 0],
      [false, 2, 0],
      [true, 3, 1],
    ]);
  });

  it.each([
    ['of this version', createSqsClient],
    ['of the version before native retries', sqsWithOldGroups],
  ])('and a release keep a tracked job %s', async (_, createClient) => {
    const queue = await makeQueue();
    let isSlow = false;
    const client = dynamoWaiting((command) =>
      isSlow && command === 'UpdateItemCommand' ? sleep(500) : undefined,
    );
    const backend = open({ tracking: dynamoTracking({ client, table: setup.table }) });
    const job = newJob({ queue, opts });
    await open({ client: createClient() }).add(job);
    const first = await claimOne({ backend, queue });
    isSlow = true;
    const released = backend.release({ lease: first });
    const other = open();
    const second = await claimOne({ backend: other, queue });
    expect(await released).toBe(true);
    expect(attemptOf(second)).toEqual([false, 1, 0]);
    await other.retry({ lease: second, error: 'boom', runAt: Date.now() });
    const third = await claimOne({ backend: other, queue });
    expect(attemptOf(third)).toEqual([false, 2, 0]);
    await other.complete({ lease: third, result: 1 });
    await expectNothingLeft({ backend: other, queue });
  });
});

describe('a flow on SQS', () => {
  async function newParent({ data = null }: { data?: unknown } = {}) {
    const queue = await makeQueue();
    const children = ['a', 'b'].map((id) => ({ queue, id, name: 'child' }));
    const parent = { ...newJob({ queue, data }), runAt: AFTER_CHILDREN, children };
    const record = (backend: Backend, id: string, result: unknown) =>
      backend.children?.record({ parent, child: refKey({ queue, id }), result });
    return { parent, record, asked: { ...parent, afterChildren: true } };
  }

  it('needs tracking for a job with children, and not for the children', async () => {
    const [steps, light] = [await makeQueue(), await makeQueue()];
    const kiq = createKiq({
      backend: open({ tracking: dynamoTracking({ ...setup.tracking, except: [light] }) }),
    });
    const step = kiq.task('step', { queue: light }, async () => 'done');
    const all = kiq.task('all', { queue: steps }, async (_: null, ctx) =>
      (await ctx.childResults()).map(({ result }) => result),
    );
    const children = [{ task: step, data: undefined }];
    const wrong = kiq.flow({ task: { queue: light, name: 'step' }, data: null, children });
    await expect(wrong).rejects.toThrow('a job with children is not supported by the sqs backend');
    const worker = kiq.worker({ queues: [steps, light], concurrency: 2 });
    await worker.start();
    const handle = await kiq.flow({ task: all, data: null, children });
    expect(await handle.result({ timeout: 10_000 })).toEqual(['done']);
    await worker.close();
    const [child] = handle.children;
    await expect(child?.cancel()).rejects.toThrow('cancelling a job');
  });

  it('refuses a result that would not fit in the row of the parent', async () => {
    const backend = open();
    const { parent, record, asked } = await newParent({ data: 'x'.repeat(200_000) });
    await backend.add(parent);
    await record(backend, 'a', 'x'.repeat(100_000));
    const tooBig = record(backend, 'b', 'x'.repeat(100_000));
    await expect(tooBig).rejects.toThrow(`the child results of job ${parent.id} are over 350000 bytes`);
    expect(await backend.runNow(asked)).toBe(false);
    await record(backend, 'b', 'small');
    expect(await backend.runNow(asked)).toBe(true);
  });

  it('sends the message of a released parent again after a crash', async () => {
    const { parent, record, asked } = await newParent();
    const crashing = open({ client: spyOnSqs(({ command }) => command.startsWith('Send')).client });
    await crashing.add(parent);
    for (const id of ['a', 'b']) await record(crashing, id, id);
    await expect(crashing.runNow(asked)).rejects.toThrow('failed');
    const backend = open();
    await backend.runNow(asked);
    await backend.runNow(asked);
    const lease = await claimOne({ backend, queue: parent.queue });
    expect(lease.job).toMatchObject({ id: parent.id, attemptsMade: 1 });
    expect(await backend.complete({ lease, result: null })).toBe(true);
    await expect.poll(() => jobsIn(parent.queue)).toBe(0);
  });
});

describe('a dead-letter queue', () => {
  const urlOf = (queue: string): string => setup.options.jobsUrl(queue, 0);
  const without = (queue: string) => ({ tracking: dynamoTracking({ ...setup.tracking, except: [queue] }) });

  async function makeDead(): Promise<{ queue: string; dead: string; deadLettersUrl: () => string }> {
    const [queue, dead] = [await makeQueue(), await makeQueue()];
    return { queue, dead, deadLettersUrl: () => urlOf(dead) };
  }

  /** Moves the only dead letter to a queue, as SQS does: as a new message in the same group. */
  async function redrive({ dead, to }: { dead: string; to: string }) {
    const from = { QueueUrl: urlOf(dead) };
    const { Messages = [] } = await setup.sqs.send(
      new ReceiveMessageCommand({
        ...{ ...from, MaxNumberOfMessages: 10, WaitTimeSeconds: 1 },
        MessageSystemAttributeNames: ['MessageGroupId'],
      }),
    );
    expect(Messages).toHaveLength(1);
    const [{ Body = '', ReceiptHandle, Attributes = {} } = {}] = Messages;
    await setup.sqs.send(
      new SendMessageCommand({
        ...{ QueueUrl: urlOf(to), MessageBody: Body },
        ...{ MessageGroupId: Attributes.MessageGroupId, MessageDeduplicationId: randomUUID() },
      }),
    );
    await setup.sqs.send(new DeleteMessageCommand({ ...from, ReceiptHandle }));
    return JSON.parse(Body);
  }

  async function addAndFail(args: { backend: Backend; job: NewJob }): Promise<void> {
    const { backend, job } = args;
    await backend.add(job);
    const lease = await claimOne({ backend, queue: job.queue });
    expect(await backend.fail({ lease, error: 'boom' })).toBe(true);
  }

  async function expectMessages(
    { queue, dead }: { queue: string; dead: string },
    counts: [number, number],
  ): Promise<void> {
    await expect
      .poll(async () => [await jobsIn(queue), await setup.messagesIn(urlOf(dead))], { timeout: 20_000 })
      .toEqual(counts);
  }

  async function expectNothingToRun({ backend, queue }: { backend: Backend; queue: string }): Promise<void> {
    await expect
      .poll(async () => [await backend.claim({ queue, max: 1, leaseMs: LEASE_MS }), await jobsIn(queue)])
      .toEqual([[], 0]);
  }

  describe.each([
    [
      'tracked',
      open,
      (options: Partial<SqsBackendOptions>) => {
        const breaks: Breaks = ({ command, input }) =>
          command === 'UpdateItemCommand' && input.includes('finishedAt');
        return open({
          tracking: dynamoTracking({ client: dynamoFailingOn(breaks), table: setup.table }),
          ...options,
        });
      },
    ],
    [
      'light',
      openLight,
      (options: Partial<SqsBackendOptions>) => {
        const { client } = spyOnSqs(({ command }) => command === 'DeleteMessageBatchCommand');
        return openLight({ client, ...options });
      },
    ],
  ])('of %s jobs', (_, openBackend, openCrashing) => {
    it('gets each job that fails for good, and a redrive runs it with fresh attempts', async () => {
      const { queue, dead, deadLettersUrl } = await makeDead();
      const backend = openBackend({ deadLettersUrl });
      const job = newJob({ queue, data: { to: 'ada' }, opts: { attempts: 2 } });
      await backend.add(job);
      const first = await claimOne({ backend, queue });
      await backend.retry({ lease: first, error: 'first', runAt: Date.now() });
      const startedAt = Date.now();
      const second = await claimOne({ backend, queue });
      expect(await setup.messagesIn(urlOf(dead))).toBe(0);
      expect(await backend.fail({ lease: second, error: 'boom' })).toBe(true);
      await expect.poll(() => jobsIn(queue)).toBe(0);

      const letter = await redrive({ dead, to: queue });
      expect(letter).toMatchObject({ queue, id: job.id, error: 'boom', job: { data: job.data } });
      expect(letter.finishedAt).toBeGreaterThanOrEqual(startedAt);
      const again = await claimOne({ backend, queue });
      expect(again).toMatchObject({
        stalled: false,
        job: { data: job.data, attemptsMade: 1, stalledCount: 0 },
      });
      expect(again.job).not.toHaveProperty('lastError');

      expect(await backend.fail({ lease: again, error: 'again' })).toBe(true);
      expect(await redrive({ dead, to: queue })).toMatchObject({ error: 'again' });
      const last = await claimOne({ backend, queue });
      expect(await backend.complete({ lease: last, result: 1 })).toBe(true);
      await expectMessages({ queue, dead }, [0, 0]);
    });

    it('gets a retried job once, and a redriven one can be retried too', async () => {
      const { queue, dead, deadLettersUrl } = await makeDead();
      const backend = openBackend({ deadLettersUrl });
      await backend.add(newJob({ queue, opts: { attempts: 2 } }));
      const retry = async (): Promise<Lease> => {
        const lease = await claimOne({ backend, queue });
        expect(lease).toMatchObject({ stalled: false, job: { attemptsMade: 1, stalledCount: 0 } });
        await backend.retry({ lease, error: 'boom', runAt: Date.now() });
        return claimOne({ backend, queue });
      };
      expect(await backend.fail({ lease: await retry(), error: 'boom' })).toBe(true);
      await expectMessages({ queue, dead }, [0, 1]);

      await redrive({ dead, to: queue });
      const last = await retry();
      expect(last).toMatchObject({ stalled: false, job: { attemptsMade: 2, stalledCount: 0 } });
      expect(await backend.complete({ lease: last, result: 1 })).toBe(true);
      await expectMessages({ queue, dead }, [0, 0]);
    });

    it('keeps the job in its queue when it can not be sent', async () => {
      const { queue, dead, deadLettersUrl } = await makeDead();
      const { client } = spyOnSqs(({ command, input }) => command.startsWith('Send') && input.includes(dead));
      const broken = openBackend({ deadLettersUrl, client });
      await broken.add(newJob({ queue }));
      const lease = await claimOne({ backend: broken, queue, leaseMs: 1_000 });
      await expect(broken.fail({ lease, error: 'boom' })).rejects.toThrow('failed');
      await expect.poll(() => jobsIn(queue)).toBe(1);

      const backend = openBackend({ deadLettersUrl });
      const stalled = await claimOne({ backend, queue });
      expect(stalled).toMatchObject({ stalled: true, job: { attemptsMade: 2 } });
      expect(await backend.fail({ lease: stalled, error: 'stalled' })).toBe(true);
      await expectMessages({ queue, dead }, [0, 1]);
    });

    it('gets a job once when the worker crashes right after it sent it', async () => {
      const { queue, dead, deadLettersUrl } = await makeDead();
      const crashing = openCrashing({ deadLettersUrl });
      await crashing.add(newJob({ queue }));
      const lost = await claimOne({ backend: crashing, queue, leaseMs: 1_000 });
      expect(await crashing.fail({ lease: lost, error: 'boom' }).catch(() => false)).toBe(false);
      await expect.poll(() => setup.messagesIn(urlOf(dead))).toBe(1);

      const backend = openBackend({ deadLettersUrl });
      await backend.release({ lease: await claimOne({ backend, queue }) });
      const lease = await claimOne({ backend, queue });
      expect(await backend.fail({ lease, error: 'stalled' })).toBe(true);
      await expectMessages({ queue, dead }, [0, 1]);
      await redrive({ dead, to: queue });
      expect(await claimOne({ backend, queue })).toMatchObject({ job: { attemptsMade: 1, stalledCount: 0 } });
    });

    it('runs a job that was redriven to the queue of other jobs', async () => {
      const { queue, dead, deadLettersUrl } = await makeDead();
      const other = await makeQueue();
      const backend = openBackend({ deadLettersUrl });
      const job = newJob({ queue });
      await addAndFail({ backend, job });
      await redrive({ dead, to: other });
      await openBackend().claim({ queue: other, max: 1, leaseMs: 1_000 });
      expect(await claimOne({ backend, queue })).toMatchObject({ job: { id: job.id, attemptsMade: 1 } });
      await expect.poll(() => jobsIn(other)).toBe(0);
    });
  });

  it('gets all the data of a big job, and shortens its error', async () => {
    const { queue, dead, deadLettersUrl } = await makeDead();
    const backend = openLight({ deadLettersUrl });
    const data = 'é'.repeat(170_000);
    await backend.add(newJob({ queue, data }));
    const lease = await claimOne({ backend, queue });
    expect(await backend.fail({ lease, error: '\0'.repeat(2_000_000) })).toBe(true);
    const letter = await redrive({ dead, to: queue });
    expect(letter.job.data).toBe(data);
    expect(letter.error).toHaveLength(10_000);
  });

  it('gets jobs that also stay in the table', async () => {
    const { queue, dead, deadLettersUrl } = await makeDead();
    const light = open({ deadLettersUrl, ...without(queue) });
    const job = newJob({ queue });
    await addAndFail({ backend: light, job });
    expect(await light.list({ queue, state: 'failed', limit: 5 })).toMatchObject([{ id: job.id }]);
    expect(await setup.messagesIn(urlOf(dead))).toBe(1);

    const tracked = await makeDead();
    const backend = open({ deadLettersUrl: tracked.deadLettersUrl });
    const kept = newJob({ queue: tracked.queue });
    await addAndFail({ backend, job: kept });
    expect(await backend.get(kept)).toMatchObject({ state: 'failed', error: 'boom' });
  });

  it('is not needed', async () => {
    const queue = await makeQueue();
    const { client, count } = spyOnSqs();
    await addAndFail({ backend: openLight({ client }), job: newJob({ queue }) });
    expect(count('SendMessageBatchCommand')).toBe(1);
    expect(await jobsIn(queue)).toBe(0);
  });

  it('does not run a tracked job that already ran again', async () => {
    const { queue, dead, deadLettersUrl } = await makeDead();
    const backend = open({ deadLettersUrl });
    const job = newJob({ queue });
    await addAndFail({ backend, job });
    expect(await backend.runNow(job)).toBe(true);
    await backend.complete({ lease: await claimOne({ backend, queue }), result: 1 });
    await redrive({ dead, to: queue });
    await expectNothingToRun({ backend, queue });
    expect(await backend.get(job)).toMatchObject({ state: 'completed' });
  });

  it('does not run a tracked job that failed once more since', async () => {
    const { queue, dead, deadLettersUrl } = await makeDead();
    const job = newJob({ queue });
    await addAndFail({ backend: open({ deadLettersUrl }), job });
    const backend = open();
    await backend.runNow(job);
    await backend.fail({ lease: await claimOne({ backend, queue }), error: 'later' });
    await redrive({ dead, to: queue });
    await expectNothingToRun({ backend, queue });
    expect(await backend.get(job)).toMatchObject({ state: 'failed', error: 'later' });
  });

  it('does not run a tracked job that is gone, or whose id belongs to a new job', async () => {
    const { queue, dead, deadLettersUrl } = await makeDead();
    const backend = open({ deadLettersUrl });
    const opts = { jobId: 'again', keepFailedMs: 0 };
    await addAndFail({ backend, job: newJob({ queue, id: 'again', opts }) });
    await backend.add(newJob({ queue, id: 'again', data: 'new', opts }));
    await redrive({ dead, to: queue });
    const lease = await claimOne({ backend, queue });
    expect(lease.job).toMatchObject({ data: 'new', attemptsMade: 1 });
    await backend.complete({ lease, result: 1 });
    await expectNothingToRun({ backend, queue });

    await addAndFail({ backend, job: newJob({ queue, id: 'gone', opts: { keepFailedMs: 0 } }) });
    await redrive({ dead, to: queue });
    const now = Date.now();
    vi.spyOn(Date, 'now').mockImplementation(() => now + 90_000);
    await expect(claimOne({ backend, queue })).rejects.toThrow("failed job gone can't run again");
    await expectNothingToRun({ backend, queue });
  });

  it('lets a redriven job hold its deduplication id again', async () => {
    const { queue, dead, deadLettersUrl } = await makeDead();
    const backend = open({ deadLettersUrl });
    const opts = { deduplication: { id: 'x' } };
    const job = newJob({ queue, opts });
    await addAndFail({ backend, job });
    await redrive({ dead, to: queue });
    await claimOne({ backend, queue });
    expect(await backend.add(newJob({ queue, opts }))).toEqual({ id: job.id, created: false });
  });

  it('gets the child that failed and not its parent, which runs after the redrive', async () => {
    const { queue: light, dead, deadLettersUrl } = await makeDead();
    const steps = await makeQueue();
    const kiq = createKiq({ backend: open({ deadLettersUrl, ...without(light) }) });
    const step = vi.fn(async () => 'done').mockRejectedValueOnce(new Error('boom'));
    const child = kiq.task('step', { queue: light }, step);
    const all = kiq.task('all', { queue: steps }, async (_: null, ctx) =>
      (await ctx.childResults()).map(({ result }) => result),
    );
    const worker = kiq.worker({ queues: [steps, light], concurrency: 2 });
    const failed = vi.fn();
    worker.on('failed', failed);
    await worker.start();
    const handle = await kiq.flow({ task: all, data: null, children: [{ task: child, data: undefined }] });
    await expect.poll(() => failed.mock.calls.length).toBe(1);
    expect(await handle.state()).toBe('failed');
    await redrive({ dead, to: light });
    await expect.poll(() => handle.state()).toBe('completed');
    expect(await handle.result()).toEqual(['done']);
    await worker.close();
  });
});

describe('a shared SQS queue', () => {
  const shared = `shared-${randomUUID()}`;
  const jobsUrl = (): string => setup.options.jobsUrl(shared, 0);

  it('gives each kiq queue its own jobs, and gives back the ones nobody here wants', async () => {
    await setup.createQueue(shared);
    const [mails, reports] = [`mails-${randomUUID()}`, `reports-${randomUUID()}`];
    const { client, count } = spyOnSqs();
    const both = openLight({ jobsUrl, client });
    for (const queue of [mails, reports, mails]) await both.add(newJob({ queue }));
    const leases = [
      ...(await claimJobs({ backend: both, queue: reports, count: 1, leaseMs: 2_000 })),
      ...(await claimJobs({ backend: both, queue: mails, count: 2, leaseMs: 2_000 })),
    ];
    await Promise.all(leases.map((lease) => both.complete({ lease, result: null })));
    expect(count('ReceiveMessageCommand')).toBeLessThan(6);

    const stranger = openLight({ jobsUrl });
    await both.close();
    await both.add(newJob({ queue: mails, id: 'kept' }));
    await stranger.claim({ queue: reports, max: 1, leaseMs: 2_000 });
    const lease = await claimOne({ backend: both, queue: mails, leaseMs: 2_000 });
    expect(lease).toMatchObject({ stalled: false, job: { id: 'kept', attemptsMade: 1 } });
  });

  it('gives back the jobs it holds when its last worker closes', async () => {
    const [mails, reports] = [`mails-${randomUUID()}`, `reports-${randomUUID()}`];
    const backend = openLight({ jobsUrl });
    const watcher = backend.watch({ queue: reports });
    const ids = Array.from({ length: 60 }, (_, n) => String(n));
    await Promise.all(ids.map((id) => backend.add(newJob({ queue: mails, id }))));
    await watcher.wait({ max: 50, ms: 500, signal: new AbortController().signal });
    await watcher.close();
    const leases = await claimJobs({ backend: openLight({ jobsUrl }), queue: mails, count: 60 });
    expect(new Set(leases.map(({ job }) => job.id)).size).toBe(60);
    for (const { stalled, job } of leases) expect([stalled, job.attemptsMade]).toEqual([false, 1]);
  });
});

describe('a tracked queue', () => {
  it('drops the message of a job that was removed or replaced', async () => {
    const queue = await makeQueue();
    const backend = open();
    const job = newJob({ queue, id: 'again' });
    await backend.add(job);
    await backend.remove(job);
    await backend.add(newJob({ queue, id: 'again', data: 'new' }));
    expect(await claimOne({ backend, queue })).toMatchObject({ job: { data: 'new' } });
    await expect
      .poll(async () => {
        expect(await backend.claim({ queue, max: 1, leaseMs: LEASE_MS })).toEqual([]);
        return jobsIn(queue);
      })
      .toBe(1);
  });

  it('sends nothing for a job id that exists', async () => {
    const queue = await makeQueue();
    const { client, count } = spyOnSqs();
    const backend = open({ client });
    const job = newJob({ queue, id: 'x', opts: { jobId: 'x' } });
    expect(await backend.add(job)).toEqual({ id: 'x', created: true });
    expect(await backend.add(job)).toEqual({ id: 'x', created: false });
    expect(count('SendMessageBatchCommand')).toBe(1);
  });

  it('frees the deduplication id of a job whose row is gone', async () => {
    const queue = await makeQueue();
    const backend = open();
    const opts = { deduplication: { id: 'x' } };
    await backend.add(newJob({ queue, id: 'gone', opts }));
    const Key = { pk: `job#${queue}`, sk: 'gone' };
    await DynamoDBDocumentClient.from(setup.dynamo).send(new DeleteCommand({ TableName: setup.table, Key }));
    expect(await backend.add(newJob({ queue, id: 'next', opts }))).toEqual({ id: 'next', created: true });
  });

  it('adds nothing when the same job id came in while it sent the message', async () => {
    const queue = await makeQueue();
    const opts = { jobId: 'same', deduplication: { id: 'x' } };
    const first = newJob({ queue, id: 'same', data: 'first', opts: { jobId: 'same' } });
    const client = dynamoWaiting(async (command) => {
      if (command === 'TransactWriteItemsCommand') await open().add(first);
    });
    const slow = open({ tracking: dynamoTracking({ client, table: setup.table }) });
    expect(await slow.add(newJob({ queue, id: 'same', opts }))).toEqual({ id: 'same', created: false });
    expect(await slow.get({ queue, id: 'same' })).toMatchObject({ data: 'first' });
  });

  it('completes a job whose deduplication id can not be freed, and frees the id later', async () => {
    const queue = await makeQueue();
    const client = dynamoFailingOn(({ command }) => command === 'DeleteItemCommand');
    const backend = open({ tracking: dynamoTracking({ client, table: setup.table }) });
    const opts = { deduplication: { id: 'x' } };
    await backend.add(newJob({ queue, opts }));
    expect(await backend.complete({ lease: await claimOne({ backend, queue }), result: 1 })).toBe(true);
    expect(await backend.add(newJob({ queue, opts }))).toMatchObject({ created: true });
  });

  it('waits for other transactions on its rows, but not forever', async () => {
    const queue = await makeQueue();
    const conflict = Object.assign(new Error('conflict'), { name: 'TransactionConflictException' });
    const cancelled = Object.assign(new Error('cancelled'), {
      CancellationReasons: [{ Code: 'None' }, { Code: 'TransactionConflict' }],
    });
    let failures = 0;
    const failOnce = (count: number, error: Error) =>
      failures++ < count ? Promise.reject(error) : undefined;
    const clientFor = (count: number) =>
      dynamoWaiting((command) => {
        if (command === 'TransactWriteItemsCommand') return failOnce(count, cancelled);
        return command === 'UpdateItemCommand' ? failOnce(count, conflict) : undefined;
      });
    const job = newJob({ queue, opts: { deduplication: { id: 'x' } } });

    const never = open({ tracking: dynamoTracking({ client: clientFor(100), table: setup.table }) });
    await expect(never.add(job)).rejects.toThrow('cancelled');
    await expect(never.setPaused({ queue, paused: true })).rejects.toThrow('conflict');
    failures = 0;
    const backend = open({ tracking: dynamoTracking({ client: clientFor(1), table: setup.table }) });
    expect(await backend.add(job)).toMatchObject({ created: true });
    failures = 0;
    const lease = await claimOne({ backend, queue });
    expect(lease.job.id).toBe(job.id);
  });

  it('rejects a job that DynamoDB refuses', async () => {
    const queue = await makeQueue();
    const refused = (error: Error) => {
      const client = dynamoWaiting((command) =>
        command === 'TransactWriteItemsCommand' ? Promise.reject(error) : undefined,
      );
      const backend = open({ tracking: dynamoTracking({ client, table: setup.table }) });
      return backend.add(newJob({ queue, opts: { deduplication: { id: 'x' } } }));
    };
    await expect(refused(new Error('no access'))).rejects.toThrow('no access');
    const tooBig = { CancellationReasons: [{ Code: 'ValidationError' }, { Code: 'None' }] };
    await expect(refused(Object.assign(new Error('too big'), tooBig))).rejects.toThrow('too big');
  });

  it('sends a job again when its message did not get through the first time', async () => {
    const queue = await makeQueue();
    let sends = 0;
    const sqs = spyOnSqs(({ command }) => command.startsWith('SendMessage') && ++sends === 2);
    const backend = open({ client: sqs.client });
    const job = newJob({ queue, opts: { delay: 60_000 } });
    await backend.add(job);
    await expect(backend.runNow(job)).rejects.toThrow('failed');
    expect(await backend.runNow(job)).toBe(true);
    const lease = await claimOne({ backend, queue });
    expect(lease.job.id).toBe(job.id);
    await backend.complete({ lease, result: 1 });
  });

  it('runs a failed job again once when several callers ask', async () => {
    const queue = await makeQueue();
    const backend = open();
    const job = newJob({ queue });
    await backend.add(job);
    await backend.fail({ lease: await claimOne({ backend, queue }), error: 'boom' });
    const answers = await Promise.all([1, 2, 3].map(() => backend.runNow(job)));
    expect(answers).toContain(true);
    await backend.complete({ lease: await claimOne({ backend, queue }), result: 1 });
    await expect
      .poll(async () => [await backend.claim({ queue, max: 1, leaseMs: LEASE_MS }), await jobsIn(queue)])
      .toEqual([[], 0]);
  });

  it('waits for the row of a job whose message came first', async () => {
    const queue = await makeQueue();
    const client = dynamoWaiting((command) => (command === 'PutItemCommand' ? sleep(600) : undefined));
    const slow = open({ tracking: dynamoTracking({ client, table: setup.table }) });
    const added = slow.add(newJob({ queue }));
    expect(await claimOne({ backend: open(), queue })).toMatchObject({ stalled: false });
    await added;
  });

  it('keeps a job whose row is written while a worker looks for it', async () => {
    const queue = await makeQueue();
    const [looked, written] = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
    const sender = dynamoWaiting((command) => (command === 'PutItemCommand' ? looked.promise : undefined));
    const reader = dynamoWaiting((command) => {
      if (command !== 'GetItemCommand') return undefined;
      looked.resolve();
      return written.promise;
    });
    const job = newJob({ queue });
    const added = open({ tracking: dynamoTracking({ client: sender, table: setup.table }) }).add(job);
    const claimed = claimOne({
      backend: open({ tracking: dynamoTracking({ client: reader, table: setup.table }) }),
      queue,
    });
    await added;
    written.resolve();
    expect(await claimed).toMatchObject({ stalled: false, job: { id: job.id, attemptsMade: 1 } });
  });

  it('keeps a job that reuses the id of an expired one, when its message comes before its row', async () => {
    const queue = await makeQueue();
    const backend = open();
    const opts = { jobId: 'again', keepCompletedMs: 50 };
    await backend.add(newJob({ queue, id: 'again', opts }));
    expect(await backend.complete({ lease: await claimOne({ backend, queue }), result: 1 })).toBe(true);
    await expect.poll(() => backend.get({ queue, id: 'again' })).toBeNull();
    const slow = dynamoWaiting((command) => (command === 'PutItemCommand' ? sleep(600) : undefined));
    const added = open({ tracking: dynamoTracking({ client: slow, table: setup.table }) }).add(
      newJob({ queue, id: 'again', data: 'new', opts }),
    );
    expect(await claimOne({ backend: open(), queue })).toMatchObject({ job: { data: 'new' } });
    expect(await added).toMatchObject({ created: true });
  });

  it('forgets a message that never gets a row', async () => {
    const queue = await makeQueue();
    const client = dynamoFailingOn(({ command }) => command === 'PutItemCommand');
    const broken = open({ tracking: dynamoTracking({ client, table: setup.table }) });
    await expect(broken.add(newJob({ queue }))).rejects.toThrow('PutItemCommand failed');
    const now = Date.now();
    vi.spyOn(Date, 'now').mockImplementation(() => now + 90_000);
    const backend = open();
    await expect
      .poll(async () => [await backend.claim({ queue, max: 1, leaseMs: LEASE_MS }), await jobsIn(queue)])
      .toEqual([[], 0]);
  });

  it('refuses to write the row when the message took too long to send', async () => {
    const queue = await makeQueue();
    const now = Date.now();
    const { client } = spyOnSqs(() => {
      vi.spyOn(Date, 'now').mockImplementation(() => now + 40_000);
      return false;
    });
    const job = newJob({ queue });
    await expect(open({ client }).add(job)).rejects.toThrow('took too long to send');
    vi.restoreAllMocks();
    expect(await open().get(job)).toBeNull();
  });

  it('keeps the job when the claim got through but its answer was lost', async () => {
    const queue = await makeQueue();
    const client = new DynamoDBClient(aws);
    let lost = false;
    client.middlewareStack.add(
      (next, context) => async (args) => {
        const answer = await next(args);
        if (context['commandName'] !== 'UpdateItemCommand' || lost) return answer;
        lost = true;
        return next(args);
      },
      { step: 'finalizeRequest' },
    );
    const backend = open({ tracking: dynamoTracking({ client, table: setup.table }) });
    await backend.add(newJob({ queue }));
    const lease = await claimOne({ backend, queue });
    expect(lease).toMatchObject({ stalled: false, job: { attemptsMade: 1 } });
    expect(await backend.complete({ lease, result: 1 })).toBe(true);
  });

  it('completes a job whose message can not be deleted, and drops the message later', async () => {
    const queue = await makeQueue();
    const { client } = spyOnSqs(({ command }) => command === 'DeleteMessageBatchCommand');
    const backend = open({ client });
    const job = newJob({ queue });
    await backend.add(job);
    const lease = await claimOne({ backend, queue, leaseMs: 1_000 });
    expect(await backend.complete({ lease, result: 1 })).toBe(true);
    await expect(backend.claim({ queue, max: 1, leaseMs: 1_000 })).rejects.toThrow('failed');
    const other = open();
    await expect
      .poll(async () => [await other.claim({ queue, max: 1, leaseMs: LEASE_MS }), await jobsIn(queue)], {
        timeout: 5_000,
      })
      .toEqual([[], 0]);
    expect(await other.get(job)).toMatchObject({ state: 'completed' });
  });

  it('changes nothing for a worker that lost its row to another one', async () => {
    const queue = await makeQueue();
    const [slow, other] = [open(), open()];
    const job = newJob({ queue });
    await slow.add(job);
    await slow.add(newJob({ queue }));
    const [lost, alsoLost] = await claimJobs({ backend: slow, queue, count: 2, leaseMs: 1_000 });
    if (!lost || !alsoLost) throw new Error('nothing was claimed');
    const leases = await claimJobs({ backend: other, queue, count: 2 });
    const lease = leases.find((taken) => taken.job.id === job.id);
    if (!lease) throw new Error('the job was not claimed');
    const now = Date.now();
    vi.spyOn(Date, 'now').mockImplementation(() => now - 10_000);
    const [first, second] = lost.job.id === job.id ? [lost, alsoLost] : [alsoLost, lost];
    expect(await slow.complete({ lease: first, result: 1 })).toBe(false);
    expect(await slow.retry({ lease: second, error: 'boom', runAt: now })).toBe(false);
    vi.restoreAllMocks();
    expect(await other.complete({ lease, result: 2 })).toBe(true);
    expect(await other.get(job)).toMatchObject({ state: 'completed', result: 2 });
  });

  it('drops a message of an older version while a worker runs the job', async () => {
    const queue = await makeQueue();
    const backend = open();
    const job = newJob({ queue });
    await backend.add(job);
    const lease = await claimOne({ backend, queue });
    const old = {
      kind: 'tracked',
      queue,
      id: job.id,
      runAt: 0,
      priority: 0,
      dedupeKey: 'old',
      version: 'old',
    };
    await setup.sqs.send(
      new SendMessageCommand({
        ...{ QueueUrl: setup.options.jobsUrl(queue, 0), MessageBody: JSON.stringify(old) },
        ...{ MessageGroupId: 'old', MessageDeduplicationId: 'old' },
      }),
    );
    await expect
      .poll(async () => [await backend.claim({ queue, max: 1, leaseMs: LEASE_MS }), await jobsIn(queue)])
      .toEqual([[], 1]);
    expect(await backend.complete({ lease, result: 1 })).toBe(true);
  });

  it('keeps a job forever if asked, and stores its TTL in seconds', async () => {
    const queue = await makeQueue();
    const backend = open();
    const forever = newJob({ queue, opts: { keepCompletedMs: Number.MAX_SAFE_INTEGER } });
    await backend.add(forever);
    await backend.complete({ lease: await claimOne({ backend, queue }), result: 1 });
    expect(await backend.get(forever)).toMatchObject({ state: 'completed' });
    const kept = newJob({ queue, opts: { keepCompletedMs: 60_000 } });
    await backend.add(kept);
    await backend.complete({ lease: await claimOne({ backend, queue }), result: 1 });
    const Key = { pk: `job#${queue}`, sk: kept.id };
    const command = new GetCommand({ TableName: setup.table, Key });
    const { Item } = await DynamoDBDocumentClient.from(setup.dynamo).send(command);
    expect(Item?.[ttlAttribute]).toBe(Math.ceil(Item?.['expiresAtMs'] / 1_000));
  });

  it('keeps the jobs it claimed when another claim fails, and rejects when all fail', async () => {
    const queue = await makeQueue();
    const client = dynamoFailingOn(
      ({ command, input }) => command === 'UpdateItemCommand' && input.includes('broken'),
    );
    const backend = open({ tracking: dynamoTracking({ client, table: setup.table }) });
    await Promise.all(['broken', 'good'].map((id) => backend.add(newJob({ queue, id }))));
    const claimIds = async (): Promise<string[]> => {
      const leases = await backend.claim({ queue, max: 2, leaseMs: LEASE_MS });
      return leases.map(({ job }) => job.id);
    };
    await expect.poll(claimIds).toEqual(['good']);
    await expect(claimIds()).rejects.toThrow('failed');
  });
});

describe('errors and delays', () => {
  it('rejects a claim when the SQS queue does not exist', async () => {
    const backend = openLight();
    const claim = () => backend.claim({ queue: 'missing', max: 1, leaseMs: LEASE_MS }).then(() => '', String);
    await expect.poll(claim).toContain('queue');
  });

  it('reports a message it can not read, or that belongs to the other mode', async () => {
    const queue = await makeQueue();
    const send = (MessageBody: string) =>
      setup.sqs.send(
        new SendMessageCommand({
          ...{ QueueUrl: setup.options.jobsUrl(queue, 0), MessageBody },
          ...{ MessageGroupId: randomUUID(), MessageDeduplicationId: randomUUID() },
        }),
      );
    const claim = (backend: Backend) => backend.claim({ queue, max: 1, leaseMs: 1_000 });
    await send('nope');
    const reader = openLight();
    await expect
      .poll(() => claim(reader).catch((error: unknown) => error))
      .toMatchObject({ code: 'KIQ_CORRUPT_JOB' });

    const other = await makeQueue();
    const both = { [queue]: other };
    const jobsUrl = (name: string): string => setup.options.jobsUrl(both[name] ?? name, 0);
    await openLight({ jobsUrl }).add(newJob({ queue }));
    const tracked = open({ jobsUrl });
    await expect
      .poll(() => claim(tracked).then(() => '', String), { timeout: 5_000 })
      .toContain('is tracked here');
    await open({ jobsUrl }).add(newJob({ queue }));
    const light = openLight({ jobsUrl });
    await expect
      .poll(() => claim(light).then(() => '', String), { timeout: 5_000 })
      .toContain('is not tracked here');
  });

  it('receives in parallel while a queue is busy, and once when it is quiet', async () => {
    const queue = await makeQueue();
    const client = createSqsClient();
    let [now, most] = [0, 0];
    client.middlewareStack.add(
      (next, context) => async (args) => {
        const isReceive = context['commandName'] === 'ReceiveMessageCommand';
        if (!isReceive || !JSON.stringify(args.input).includes(queue)) return next(args);
        now += 1;
        most = Math.max(most, now);
        return next(args).finally(() => {
          now -= 1;
        });
      },
      { step: 'initialize' },
    );
    const backend = openLight({ client });
    const ids = Array.from({ length: 200 }, (_, n) => String(n));
    await Promise.all(ids.map((id) => backend.add(newJob({ queue, id }))));
    const claimed = new Set<string>();
    while (claimed.size < ids.length) {
      const leases = await backend.claim({ queue, max: 50, leaseMs: LEASE_MS });
      for (const { job } of leases) claimed.add(job.id);
      await Promise.all(leases.map((lease) => backend.complete({ lease, result: null })));
    }
    expect(most).toBeGreaterThan(1);
    expect(most).toBeLessThanOrEqual(5);
    const watcher = backend.watch({ queue });
    const stopped = new AbortController();
    const waiting = watcher.wait({ max: 50, ms: 60_000, signal: stopped.signal });
    await expect.poll(() => now, { timeout: 60_000 }).toBe(1);
    stopped.abort();
    await waiting;
    await watcher.close();
  });

  it('keeps receiving for a watcher when another one closes', async () => {
    const queue = await makeQueue();
    const backend = openLight();
    const watchers = [backend.watch?.({ queue }), backend.watch?.({ queue })];
    const waiting = watchers[1]?.wait({ max: 1, ms: 10_000, signal: new AbortController().signal });
    await watchers[0]?.close();
    await openLight().add(newJob({ queue }));
    await waiting;
    expect(await backend.claim({ queue, max: 1, leaseMs: LEASE_MS })).toHaveLength(1);
    await watchers[1]?.close();
  });

  it('sends a job that is too far away around again', async () => {
    const queue = await makeQueue();
    const { client, count } = spyOnSqs();
    const { delaysUrl } = (await setUpAws()).options;
    const backend = openLight({ client, delaysUrl });
    const early = newJob({ queue, opts: { delay: 3_600_000 } });
    await setup.sqs.send(
      new SendMessageCommand({
        QueueUrl: delaysUrl,
        MessageBody: JSON.stringify({
          ...{ kind: 'light', queue, id: early.id, runAt: early.runAt, priority: 0, dedupeKey: 'x' },
          job: { ...early, attemptsMade: 0, stalledCount: 0 },
        }),
      }),
    );
    expect(await backend.claim({ queue, max: 1, leaseMs: LEASE_MS })).toEqual([]);
    await expect.poll(() => count('DeleteMessageBatchCommand')).toBe(1);
    expect(count('SendMessageBatchCommand')).toBe(1);
    await expect.poll(() => setup.messagesIn(delaysUrl)).toBe(1);
  });

  it('moves a delayed job that comes in when nobody waits anymore', async () => {
    const queue = await makeQueue();
    const { delaysUrl } = (await setUpAws()).options;
    const backend = openLight({ delaysUrl });
    const watcher = backend.watch({ queue });
    await watcher.wait({ max: 1, ms: 20_000, signal: AbortSignal.timeout(200) });
    await backend.add(newJob({ queue, opts: { delay: 50 } }));
    await expect.poll(() => jobsIn(queue)).toBe(1);
    await watcher.close();
  });

  it('stops waiting at once when it is aborted, and leaves no receive open that takes later jobs', async () => {
    const queue = await makeQueue();
    const watcher = openLight().watch({ queue });
    const startedAt = Date.now();
    expect(await watcher.wait({ max: 1, ms: 20_000, signal: AbortSignal.timeout(200) })).toBe(false);
    expect(Date.now() - startedAt).toBeLessThan(2_000);
    await watcher.close();
    const next = openLight();
    await next.add(newJob({ queue }));
    expect(await claimOne({ backend: next, queue })).toMatchObject({ stalled: false });
  });

  it('receives again for a watcher that comes while the last one closes', async () => {
    const queue = await makeQueue();
    const backend = openLight();
    const first = backend.watch({ queue });
    await first.wait({ max: 1, ms: 20_000, signal: AbortSignal.timeout(200) });
    const closing = Promise.all([first.close(), backend.close()]);
    const second = backend.watch({ queue });
    const waiting = second.wait({ max: 1, ms: 20_000, signal: AbortSignal.timeout(20_000) });
    await closing;
    await openLight().add(newJob({ queue }));
    expect(await waiting).toBe(true);
    await second.close();
  });

  it('closes when a receive never ends', async () => {
    vi.useFakeTimers();
    const { client } = spyOnSqs();
    vi.spyOn(client, 'send').mockImplementation(async (_: unknown, options?: unknown) => {
      const { abortSignal } = Object(options);
      await new Promise((_, reject) =>
        abortSignal.addEventListener('abort', () => reject(new Error('aborted'))),
      );
    });
    const watcher = openLight({ client }).watch({ queue: 'stuck' });
    const waiting = watcher.wait({ max: 1, ms: 100, signal: new AbortController().signal });
    await vi.advanceTimersByTimeAsync(100);
    await waiting;
    const closing = watcher.close();
    await vi.advanceTimersByTimeAsync(12_000);
    await closing;
    vi.useRealTimers();
  });
});

it('completes each of 300 jobs exactly once with 5 workers', async () => {
  const queue = await makeQueue();
  const runs = new Map<number, number>();
  const kiqs = Array.from({ length: 5 }, () => createKiq({ backend: open() }));
  const tasks = kiqs.map((kiq) =>
    kiq.task('count', { queue }, async (n: number) => {
      runs.set(n, (runs.get(n) ?? 0) + 1);
    }),
  );
  const numbers = Array.from({ length: 300 }, (_, n) => n);
  await Promise.all(numbers.map((n) => tasks[0]?.kiq(n)));
  const workers = kiqs.map((kiq) => kiq.worker({ concurrency: 8 }));
  await Promise.all(workers.map((worker) => worker.start()));
  await expect
    .poll(() => open().counts({ queue }), { timeout: 30_000, interval: 500 })
    .toMatchObject({ completed: 300 });
  await Promise.all(workers.map((worker) => worker.close()));
  expect([...runs.keys()].toSorted((a, b) => a - b)).toEqual(numbers);
  expect([...runs.values()].every((count) => count === 1)).toBe(true);
});

it.each([
  ['bull', (name: string, kiq: Kiq) => new BullQueue(name, { kiq })],
  ['bullmq', (name: string, kiq: Kiq) => new BullMqQueue(name, { kiq })],
])('sends the jobs of addBulk in %s in one request', async (_, createQueue) => {
  const name = await makeQueue();
  const { client, count } = spyOnSqs();
  const queue = createQueue(name, createKiq({ backend: openLight({ client }) }));
  await queue.addBulk([1, 2, 3].map((data) => ({ name: 'a', data })));
  await queue.close();
  expect(count('SendMessageBatchCommand')).toBe(1);
  expect(await jobsIn(name)).toBe(3);
});

describe('priorities', () => {
  async function openLevels(openBackend: typeof open): Promise<{ backend: Backend; queue: string }> {
    const queue = `q-${randomUUID()}`;
    await setup.createQueue(queue, 3);
    const { delaysUrl } = (await setUpAws()).options;
    return { backend: openBackend({ delaysUrl, priorities: { [queue]: [1, 10] } }), queue };
  }

  describe.each([
    ['tracked', open],
    ['light', openLight],
  ])('of %s jobs', (_, openBackend) => {
    it('empty the urgent levels first', async () => {
      const { backend, queue } = await openLevels(openBackend);
      for (const priority of [11, 10, 2, 1, 0]) {
        await backend.add(newJob({ queue, id: `p${priority}`, opts: { priority } }));
      }
      const ids: string[] = [];
      for (let i = 0; i < 5; i++) ids.push((await claimOne({ backend, queue })).job.id);
      expect(ids).toEqual(['p1', 'p0', 'p10', 'p2', 'p11']);
    });

    it('stay the same after a delay and a retry', async () => {
      const { backend, queue } = await openLevels(openBackend);
      const inLastLevel = (): Promise<number> => setup.messagesIn(setup.options.jobsUrl(queue, 2));
      await backend.add(newJob({ queue, opts: { priority: 11, delay: 300, attempts: 2 } }));
      const lease = await claimOne({ backend, queue });
      expect(await inLastLevel()).toBe(1);
      await backend.retry({ lease, error: 'x', runAt: Date.now() });
      expect((await claimOne({ backend, queue })).job.attemptsMade).toBe(2);
      expect(await inLastLevel()).toBe(1);
    });
  });

  it('are refused on a queue without levels', async () => {
    const { backend } = await openLevels(open);
    const queue = await makeQueue();
    await expect(backend.add(newJob({ queue, opts: { priority: 1 } }))).rejects.toThrow(
      `without priorities for queue ${queue}`,
    );
    expect(await backend.add(newJob({ queue }))).toMatchObject({ created: true });
  });

  it('need a URL for each level', () => {
    const jobsUrl = (queue: string): string => queue;
    expect(() => openLight({ jobsUrl, priorities: { mail: [1] } })).toThrow('for each priority level');
  });
});

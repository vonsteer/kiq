import { randomUUID } from 'node:crypto';
import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
  waitUntilTableExists,
} from '@aws-sdk/client-dynamodb';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { type DynamoTrackingOptions, dynamoTracking, tableDefinition } from '../src/backends/sqs/dynamodb.js';
import { sqsBackend } from '../src/backends/sqs/index.js';
import { AFTER_CHILDREN, refKey } from '../src/children.js';
import { createKiq } from '../src/kiq.js';
import type { Backend, JobOptions, Lease } from '../src/types.js';
import { claimJobs, newJob } from './conformance.js';
import { aws } from './env.js';
import { type AwsSetup, setUpAws } from './sqs-setup.js';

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

function open(tracking: Partial<DynamoTrackingOptions> = {}): Backend {
  const backend = sqsBackend({
    ...setup.options,
    tracking: dynamoTracking({ ...setup.tracking, ...tracking }),
  });
  opened.push(backend);
  return backend;
}

async function makeQueue(): Promise<string> {
  const queue = `q-${randomUUID()}`;
  await setup.createQueue(queue);
  return queue;
}

async function claimNew(args: {
  backend: Backend;
  queue: string;
  id: string;
  opts: JobOptions;
}): Promise<Lease> {
  await args.backend.add(newJob(args));
  const [lease] = await claimJobs({ ...args, count: 1 });
  if (!lease) throw new Error('nothing was claimed');
  return lease;
}

async function finish(args: {
  backend: Backend;
  queue: string;
  id: string;
  opts: JobOptions;
}): Promise<void> {
  expect(await args.backend.complete({ lease: await claimNew(args), result: null })).toBe(true);
}

/** Counts the looks at the index. */
function countLooks(): { client: DynamoDBClient; looks(): number } {
  const client = new DynamoDBClient(aws);
  let looks = 0;
  client.middlewareStack.add(
    (next) => (args) => {
      if ('IndexName' in args.input) looks += 1;
      return next(args);
    },
    { step: 'initialize' },
  );
  return { client, looks: () => looks };
}

describe('the newest finished jobs on SQS', () => {
  it('refuses a count without keepCounts', async () => {
    const kiq = createKiq({ backend: open({ keepCounts: false }) });
    const added = kiq.add({ queue: 'q', name: 'test', data: null, opts: { keepCompletedCount: 5 } });
    await expect(added).rejects.toMatchObject({ code: 'KIQ_UNSUPPORTED' });
  });

  it('never looks at the index for a job without a count', async () => {
    const queue = await makeQueue();
    const { client, looks } = countLooks();
    await finish({ backend: open({ client }), queue, id: 'a', opts: {} });
    expect(looks()).toBe(0);
  });

  it('looks for about ten jobs out of each count', async () => {
    const queue = await makeQueue();
    const { client, looks } = countLooks();
    const backend = open({ client });
    const random = vi.spyOn(Math, 'random').mockReturnValue(0.11);
    await finish({ backend, queue, id: 'a', opts: { keepCompletedCount: 100 } });
    expect(looks()).toBe(0);
    random.mockReturnValue(0.09);
    await finish({ backend, queue, id: 'b', opts: { keepCompletedCount: 100 } });
    expect(looks()).toBe(1);
  });

  it('counts the failed jobs of a queue that is not tracked', async () => {
    const queue = await makeQueue();
    const backend = open({ except: [queue] });
    for (const id of ['a', 'b', 'c']) {
      const lease = await claimNew({ backend, queue, id, opts: { keepFailedCount: 2 } });
      expect(await backend.fail({ lease, error: 'boom' })).toBe(true);
    }
    const failed = await backend.list({ queue, state: 'failed', limit: 10 });
    expect(failed.map(({ id }) => id).toSorted()).toEqual(['b', 'c']);
  });

  it('counts a parent that fails because of its child', async () => {
    const queue = await makeQueue();
    const backend = open();
    const opts = { keepFailedCount: 1 };
    const lease = await claimNew({ backend, queue, id: 'old', opts });
    await backend.fail({ lease, error: 'boom' });
    const child = { queue, id: 'child', name: 'child' };
    const parent = { ...newJob({ queue, id: 'parent', opts }), runAt: AFTER_CHILDREN, children: [child] };
    await backend.add(parent);
    const waiting = await backend.get(parent);
    if (!waiting) throw new Error('the parent is gone');
    const failParent = () =>
      backend.children?.failParent({ parent: waiting, child: refKey(child), error: 'boom' });
    expect(await failParent()).toBe(true);
    expect(await failParent()).toBe(false);
    expect(await backend.get({ queue, id: 'old' })).toBeNull();
    expect(await backend.get(parent)).toMatchObject({ state: 'failed' });
  });

  it('finishes the job and reports the error when the table has no index', async () => {
    const queue = await makeQueue();
    const table = `kiq-test-plain-${randomUUID()}`;
    await setup.dynamo.send(new CreateTableCommand(tableDefinition(table)));
    await waitUntilTableExists({ client: setup.dynamo, minDelay: 1, maxWaitTime: 60 }, { TableName: table });
    const backend = open({ table });
    await finish({ backend, queue, id: 'a', opts: { keepCompletedCount: 1 } });
    expect(await backend.get({ queue, id: 'a' })).toMatchObject({ state: 'completed' });
    await expect(backend.claim({ queue, max: 1, leaseMs: 1_000 })).rejects.toThrow();
    await setup.dynamo.send(new DeleteTableCommand({ TableName: table }));
  });
});

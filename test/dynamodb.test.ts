import { randomUUID } from 'node:crypto';
import { CreateTableCommand, DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient, GetCommand, PutCommand, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { dynamoBackend, tableDefinition, ttlAttribute } from '../src/backends/dynamodb/index.js';
import { jobKey } from '../src/backends/dynamodb/keys.js';
import { createStore } from '../src/backends/dynamodb/store.js';
import { take } from '../src/backends/dynamodb/take.js';
import { createKiq } from '../src/kiq.js';
import type { JobRef } from '../src/types.js';
import { claimJobs, newJob, runConformance } from './conformance.js';
import { aws } from './env.js';

const table = `kiq-dynamodb-${randomUUID()}`;
const client = new DynamoDBClient(aws);
const documents = DynamoDBDocumentClient.from(client);
const backend = dynamoBackend({ client, table });

beforeAll(async () => {
  await client.send(new CreateTableCommand(tableDefinition(table)));
});
afterAll(() => client.destroy());

runConformance({
  name: 'dynamodb',
  makeBackend: async () => ({
    backend,
    corrupt: async (ref: JobRef) => {
      await documents.send(
        new UpdateCommand({
          TableName: table,
          Key: { pk: jobKey(ref) },
          UpdateExpression: 'SET opts = :opts',
          ExpressionAttributeValues: { ':opts': 'nope' },
        }),
      );
    },
  }),
});

it('completes each of 300 jobs exactly once with 5 workers', async () => {
  const runs = new Map<number, number>();
  const kiqs = Array.from({ length: 5 }, () =>
    createKiq({ backend: dynamoBackend({ client, table }), idleWait: { minMs: 20, maxMs: 100 } }),
  );
  const queue = `q-${randomUUID()}`;
  const tasks = kiqs.map((kiq) =>
    kiq.task('count', { queue }, async (n: number) => {
      runs.set(n, (runs.get(n) ?? 0) + 1);
      return n * 2;
    }),
  );
  const [task] = tasks;
  if (!task) throw new Error('no task');
  const numbers = Array.from({ length: 300 }, (_, n) => n);
  await Promise.all(numbers.map((n) => task.kiq(n)));

  const workers = kiqs.map((kiq) => kiq.worker({ concurrency: 8 }));
  await Promise.all(workers.map((worker) => worker.start()));
  await expect.poll(() => backend.counts({ queue }), { timeout: 30_000 }).toMatchObject({ completed: 300 });
  await Promise.all(workers.map((worker) => worker.close()));

  expect([...runs.keys()].toSorted((a, b) => a - b)).toEqual(numbers);
  expect([...runs.values()].every((count) => count === 1)).toBe(true);
}, 60_000);

it('keeps queues and ids with separators apart', async () => {
  const suffix = randomUUID();
  const jobs = [
    newJob({ queue: `a${suffix}`, id: 'b#c' }),
    newJob({ queue: `a${suffix}#b`, id: 'c' }),
    newJob({ queue: `a${suffix}#p1`, id: 'c', opts: { priority: 2 } }),
  ];
  for (const job of jobs) expect(await backend.add(job)).toMatchObject({ created: true });
  for (const job of jobs) {
    const listed = await backend.list({ queue: job.queue, state: 'waiting', limit: 10 });
    expect(listed.map((found) => found.id)).toEqual([job.id]);
  }
});

it('moves on to the next jobs when other claims take the first ones', async () => {
  const queue = `q-${randomUUID()}`;
  for (let i = 0; i < 20; i++) await backend.add(newJob({ queue }));
  const claims = await Promise.all(
    Array.from({ length: 4 }, () => backend.claim({ queue, max: 5, leaseMs: 30_000 })),
  );
  expect(claims.map((leases) => leases.length)).toEqual([5, 5, 5, 5]);
});

it('does not claim a job that was removed and added again since the index was read', async () => {
  const queue = `q-${randomUUID()}`;
  const store = createStore({ client, table });
  const job = newJob({ queue, id: 'again' });
  await store.add(job);
  const due = store.dueJobs({ queue, priorities: [0], at: Date.now(), pageSize: 10 });
  const [stale] = await take({ from: due, count: 1 });
  if (!stale) throw new Error('nothing is due');
  await store.remove(job);
  await store.add(newJob({ queue, id: 'again', opts: { delay: 60_000 } }));

  expect(await store.claim({ queue, candidate: stale, leaseMs: 30_000 })).toBeNull();
  expect(await store.get(job)).toMatchObject({ state: 'delayed', attemptsMade: 0 });
});

it('keeps insertion order for jobs that are retried at the same time', async () => {
  const queue = `q-${randomUUID()}`;
  const createdAt = Date.now();
  for (const id of ['z', 'm', 'a']) await backend.add({ ...newJob({ queue, id }), createdAt });
  const leases = await claimJobs({ backend, queue, count: 3 });
  const runAt = Date.now();
  for (const lease of leases.toReversed()) await backend.retry({ lease, error: 'x', runAt });
  const retried = await claimJobs({ backend, queue, count: 3 });
  expect(retried.map((lease) => lease.job.id)).toEqual(['z', 'm', 'a']);
});

it('finishes a job that is kept forever, and stores its TTL in seconds', async () => {
  const queue = `q-${randomUUID()}`;
  const forever = newJob({ queue, opts: { keepCompletedMs: Number.MAX_SAFE_INTEGER } });
  await backend.add(forever);
  const [first] = await claimJobs({ backend, queue, count: 1 });
  expect(first && (await backend.complete({ lease: first, result: 1 }))).toBe(true);
  expect(await backend.get(forever)).toMatchObject({ state: 'completed' });

  const kept = newJob({ queue, opts: { keepCompletedMs: 60_000 } });
  await backend.add(kept);
  const [second] = await claimJobs({ backend, queue, count: 1 });
  if (second) await backend.complete({ lease: second, result: 1 });
  const { Item } = await documents.send(new GetCommand({ TableName: table, Key: { pk: jobKey(kept) } }));
  expect(Item?.[ttlAttribute]).toBe(Math.ceil(Item?.['expiresAtMs'] / 1_000));
});

it('refuses to claim when the list of priorities is corrupt', async () => {
  const queue = `q-${randomUUID()}`;
  await documents.send(
    new PutCommand({ TableName: table, Item: { pk: `priorities#${queue}`, priorities: 'nope' } }),
  );
  await expect(backend.claim({ queue, max: 1, leaseMs: 1_000 })).rejects.toMatchObject({
    code: 'KIQ_CORRUPT_JOB',
  });
});

it('leaves out a job that is deleted while it lists', async () => {
  const queue = `q-${randomUUID()}`;
  const job = newJob({ queue });
  await backend.add(job);
  const racing = new DynamoDBClient(aws);
  racing.middlewareStack.add(
    (next, context) => async (args) => {
      if (context.commandName === 'GetItemCommand') await backend.remove(job);
      return next(args);
    },
    { step: 'initialize' },
  );
  const list = dynamoBackend({ client: racing, table }).list({ queue, state: 'waiting', limit: 9 });
  await expect(list).resolves.toEqual([]);
  racing.destroy();
});

it('retries a job through another backend than the one that claimed it', async () => {
  const queue = `q-${randomUUID()}`;
  const job = newJob({ queue });
  await backend.add(job);
  const [lease] = await claimJobs({ backend, queue, count: 1 });
  if (!lease) throw new Error('nothing was claimed');
  const other = dynamoBackend({ client, table });
  expect(await other.retry({ lease, error: 'x', runAt: Date.now() })).toBe(true);
  expect(await claimJobs({ backend, queue, count: 1 })).toMatchObject([{ job: { id: job.id } }]);
});

it('rejects when the table does not exist', async () => {
  const lost = dynamoBackend({ client, table: 'missing' });
  await expect(lost.add(newJob({ queue: 'q' }))).rejects.toThrow('not found');
});

it('keeps the jobs it claimed when another claim fails, and rejects when all fail', async () => {
  const flaky = new DynamoDBClient(aws);
  flaky.middlewareStack.add(
    (next) => async (args) => {
      const request = JSON.stringify(args.input);
      if (request.includes('UpdateExpression') && request.includes('bad')) throw new Error('throttled');
      return next(args);
    },
    { step: 'initialize' },
  );
  const queue = `q-${randomUUID()}`;
  const claim = () => dynamoBackend({ client: flaky, table }).claim({ queue, max: 2, leaseMs: 30_000 });
  await backend.add(newJob({ queue, id: 'bad' }));
  await backend.add(newJob({ queue, id: 'good' }));
  expect(await claim()).toMatchObject([{ job: { id: 'good' } }]);
  await expect(claim()).rejects.toThrow('throttled');
  flaky.destroy();
});

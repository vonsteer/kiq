import { randomUUID } from 'node:crypto';
import { CreateTableCommand, DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  CreateQueueCommand,
  GetQueueAttributesCommand,
  GetQueueUrlCommand,
  MessageNotInflight,
  SendMessageCommand,
  SQSClient,
} from '@aws-sdk/client-sqs';
import { DynamoDBDocumentClient, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { dynamoBackend, tableDefinition } from '../src/backends/dynamodb/index.js';
import { jobKey } from '../src/backends/dynamodb/keys.js';
import { sqsBackend } from '../src/backends/sqs/index.js';
import { createKiq } from '../src/kiq.js';
import { claimJobs, newJob, runConformance } from './conformance.js';
import { aws } from './env.js';

const table = `kiq-sqs-${randomUUID()}`;
const dynamo = new DynamoDBClient(aws);
const documents = DynamoDBDocumentClient.from(dynamo);
const sqs = new SQSClient(aws);
const queueUrl = (queue: string) => `${aws.endpoint}/${aws.credentials.accessKeyId}/${queue}`;
const backend = sqsBackend({ sqs, dynamo, table, queueUrl, waitTimeSeconds: 1 });

async function createQueue(queue: string): Promise<void> {
  await sqs.send(new CreateQueueCommand({ QueueName: queue }));
}

async function makeQueue(): Promise<string> {
  const queue = `q-${randomUUID()}`;
  await createQueue(queue);
  return queue;
}

async function messagesIn(queue: string): Promise<number> {
  const { Attributes = {} } = await sqs.send(
    new GetQueueAttributesCommand({ QueueUrl: queueUrl(queue), AttributeNames: ['All'] }),
  );
  return (
    Number(Attributes['ApproximateNumberOfMessages'] ?? 0) +
    Number(Attributes['ApproximateNumberOfMessagesNotVisible'] ?? 0) +
    Number(Attributes['ApproximateNumberOfMessagesDelayed'] ?? 0)
  );
}

function failingBackend(command: string, error = new Error(`${command} failed`)) {
  const client = new SQSClient(aws);
  client.middlewareStack.add(
    (next, context) => async (args) => {
      if (context.commandName === command) throw error;
      return next(args);
    },
    { step: 'initialize' },
  );
  return sqsBackend({ sqs: client, dynamo, table, queueUrl, waitTimeSeconds: 1 });
}

beforeAll(async () => {
  await dynamo.send(new CreateTableCommand(tableDefinition(table)));
});
afterAll(() => {
  dynamo.destroy();
  sqs.destroy();
});

runConformance({
  name: 'sqs',
  makeBackend: async () => ({
    backend,
    createQueue,
    corrupt: async (ref) => {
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

it('uses the queue URL that SQS reports', async () => {
  const queue = await makeQueue();
  const { QueueUrl } = await sqs.send(new GetQueueUrlCommand({ QueueName: queue }));
  expect(new URL(QueueUrl ?? '').pathname).toBe(new URL(queueUrl(queue)).pathname);
});

it('deletes the message of a job that was removed, and runs nothing', async () => {
  const queue = await makeQueue();
  const kiq = createKiq({ backend, idleWait: { minMs: 10, maxMs: 10 } });
  let runs = 0;
  const task = kiq.task('removed', { queue }, async () => {
    runs += 1;
  });
  const handle = await task.kiq();
  expect(await handle.cancel()).toBe(true);
  expect(await messagesIn(queue)).toBe(1);

  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await expect.poll(() => messagesIn(queue), { timeout: 5_000 }).toBe(0);
  await worker.close();
  expect(runs).toBe(0);
});

it('leaves no item when the message can not be sent', async () => {
  const queue = await makeQueue();
  const job = newJob({ queue });
  await expect(failingBackend('SendMessageCommand').add(job)).rejects.toThrow('SendMessageCommand failed');
  expect(await backend.get(job)).toBeNull();
  expect(await backend.add(job)).toMatchObject({ created: true });
});

it('runs a job once when its id was removed and added again', async () => {
  const queue = await makeQueue();
  const job = newJob({ queue, id: 'again' });
  await backend.add(job);
  await backend.remove(job);
  await backend.add(job);
  expect(await messagesIn(queue)).toBe(2);

  const [lease] = await claimJobs({ backend, queue, count: 1, leaseMs: 1_000 });
  if (!lease) throw new Error('nothing was claimed');
  expect(await backend.claim({ queue, max: 10, leaseMs: 1_000 })).toEqual([]);
  expect(await backend.complete({ lease, result: 1 })).toBe(true);
  await expect
    .poll(
      async () => {
        expect(await backend.claim({ queue, max: 10, leaseMs: 1_000 })).toEqual([]);
        return messagesIn(queue);
      },
      { timeout: 10_000 },
    )
    .toBe(0);
  expect(await backend.get(job)).toMatchObject({ state: 'completed', attemptsMade: 1 });
});

it('does not run a job early because of a message from before it was added again', async () => {
  const queue = await makeQueue();
  await backend.add(newJob({ queue, id: 'again' }));
  await backend.remove({ queue, id: 'again' });
  const delayed = newJob({ queue, id: 'again', opts: { delay: 2_000 } });
  await backend.add(delayed);
  expect(await backend.claim({ queue, max: 10, leaseMs: 30_000 })).toEqual([]);
  await claimJobs({ backend, queue, count: 1 });
  expect(Date.now()).toBeGreaterThanOrEqual(delayed.runAt);
});

it('converges when a message can not be deleted after the job completed', async () => {
  const queue = await makeQueue();
  const failing = failingBackend('DeleteMessageCommand');
  const job = newJob({ queue });
  await failing.add(job);
  const [lease] = await claimJobs({ backend: failing, queue, count: 1, leaseMs: 1_000 });
  if (!lease) throw new Error('nothing was claimed');
  await expect(failing.complete({ lease, result: 1 })).rejects.toThrow('DeleteMessageCommand failed');
  await expect
    .poll(
      async () => {
        expect(await backend.claim({ queue, max: 1, leaseMs: 1_000 })).toEqual([]);
        return messagesIn(queue);
      },
      { timeout: 10_000 },
    )
    .toBe(0);
  expect(await backend.get(job)).toMatchObject({ state: 'completed', result: 1, attemptsMade: 1 });
});

it('retries on time when the message can not be hidden after the job changed', async () => {
  const queue = await makeQueue();
  const failing = failingBackend('ChangeMessageVisibilityCommand');
  await failing.add(newJob({ queue }));
  const [lease] = await claimJobs({ backend: failing, queue, count: 1, leaseMs: 1_000 });
  if (!lease) throw new Error('nothing was claimed');
  const runAt = Date.now() + 2_000;
  await expect(failing.retry({ lease, error: 'x', runAt })).rejects.toThrow('ChangeMessageVisibility');
  const [retried] = await claimJobs({ backend, queue, count: 1 });
  expect(Date.now()).toBeGreaterThanOrEqual(runAt);
  expect(retried).toMatchObject({ stalled: false, job: { attemptsMade: 2, lastError: 'x' } });
});

it('sends a new message for an overdue job that has none', async () => {
  const queue = await makeQueue();
  const overdue = { ...newJob({ queue }), runAt: Date.now() - 120_000 };
  await dynamoBackend({ client: dynamo, table }).add(overdue);
  expect(await messagesIn(queue)).toBe(0);
  const [lease] = await claimJobs({ backend, queue, count: 1 });
  expect(lease?.job.id).toBe(overdue.id);
});

it('claims the jobs around a message that is not from kiq, and reports it', async () => {
  const queue = await makeQueue();
  await sqs.send(new SendMessageCommand({ QueueUrl: queueUrl(queue), MessageBody: 'hello' }));
  const job = newJob({ queue });
  await backend.add(job);
  const leases = await backend.claim({ queue, max: 10, leaseMs: 1_000 });
  expect(leases.map((lease) => lease.job.id)).toEqual([job.id]);
  if (leases[0]) await backend.complete({ lease: leases[0], result: null });
  await expect
    .poll(() => backend.claim({ queue, max: 10, leaseMs: 1_000 }).catch((error) => error.code), {
      timeout: 5_000,
    })
    .toBe('KIQ_CORRUPT_JOB');
});

it('stops waiting for messages when it is aborted', async () => {
  const queue = await makeQueue();
  const patient = sqsBackend({ sqs, dynamo, table, queueUrl });
  const startedAt = Date.now();
  const signal = AbortSignal.timeout(200);
  expect(await patient.claim({ queue, max: 1, leaseMs: 1_000, signal })).toEqual([]);
  expect(Date.now() - startedAt).toBeLessThan(2_000);
});

it('refuses one SQS queue for several kiq queues', async () => {
  const shared = await makeQueue();
  const crossed = sqsBackend({ sqs, dynamo, table, queueUrl: () => queueUrl(shared), waitTimeSeconds: 1 });
  await crossed.add(newJob({ queue: 'one' }));
  await expect(crossed.claim({ queue: 'two', max: 1, leaseMs: 1_000 })).rejects.toMatchObject({
    code: 'KIQ_UNSUPPORTED',
  });
});

it('stores an outcome through another backend than the one that claimed the job', async () => {
  const queue = await makeQueue();
  const other = sqsBackend({ sqs, dynamo, table, queueUrl, waitTimeSeconds: 1 });
  const job = newJob({ queue });
  await backend.add(job);
  const [first] = await claimJobs({ backend, queue, count: 1, leaseMs: 1_000 });
  expect(first && (await other.retry({ lease: first, error: 'x', runAt: Date.now() }))).toBe(true);
  const [second] = await claimJobs({ backend, queue, count: 1, leaseMs: 1_000 });
  expect(second && (await other.complete({ lease: second, result: 1 }))).toBe(true);
  expect(await backend.get(job)).toMatchObject({ state: 'completed', result: 1 });
});

it('receives nothing when it is already aborted', async () => {
  const claim = backend.claim({ queue: 'missing', max: 1, leaseMs: 1_000, signal: AbortSignal.abort() });
  await expect(claim).resolves.toEqual([]);
});

it('rejects when the queue does not exist', async () => {
  await expect(backend.claim({ queue: 'missing', max: 1, leaseMs: 1_000 })).rejects.toThrow();
});

it('releases a job whose message SQS already shows again', async () => {
  const queue = await makeQueue();
  const late = failingBackend(
    'ChangeMessageVisibilityCommand',
    new MessageNotInflight({ message: 'not in flight', $metadata: {} }),
  );
  await late.add(newJob({ queue }));
  const [lease] = await claimJobs({ backend: late, queue, count: 1 });
  expect(lease && (await late.release({ lease }))).toBe(true);
});

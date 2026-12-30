import { randomUUID } from 'node:crypto';
import { CreateTableCommand, DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { CreateQueueCommand, GetQueueAttributesCommand, SQSClient } from '@aws-sdk/client-sqs';
import { DynamoDBDocumentClient, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { afterAll, beforeAll, expect, it, vi } from 'vitest';
import { dynamoBackend, tableDefinition } from '../src/backends/dynamodb/index.js';
import { jobKey } from '../src/backends/dynamodb/keys.js';
import { createKiq } from '../src/kiq.js';
import { sqsWakeUp } from '../src/wake-ups/sqs.js';
import { newJob, runConformance } from './conformance.js';
import { aws } from './env.js';

const table = `kiq-sqs-${randomUUID()}`;
const dynamo = new DynamoDBClient(aws);
const documents = DynamoDBDocumentClient.from(dynamo);
const sqs = new SQSClient(aws);
const queueUrl = (queue: string) => `${aws.endpoint}/${aws.credentials.accessKeyId}/${queue}`;
const never = new AbortController().signal;
const openBackend = () =>
  dynamoBackend({ client: dynamo, table, wakeUp: sqsWakeUp({ client: sqs, queueUrl }) });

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
    Number(Attributes['ApproximateNumberOfMessagesNotVisible'] ?? 0)
  );
}

function clientFailingOn(command: string): SQSClient {
  const client = new SQSClient(aws);
  client.middlewareStack.add(
    (next, context) => async (args) => {
      if (context.commandName === command) throw new Error(`${command} failed`);
      return next(args);
    },
    { step: 'initialize' },
  );
  return client;
}

beforeAll(async () => {
  await dynamo.send(new CreateTableCommand(tableDefinition(table)));
});
afterAll(() => {
  dynamo.destroy();
  sqs.destroy();
});

runConformance({
  name: 'dynamodb with sqs',
  makeBackend: async () => ({
    backend: openBackend(),
    otherProcess: openBackend(),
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

it('sends one message per new job, and deletes the ones it receives', async () => {
  const queue = await makeQueue();
  const backend = openBackend();
  const job = newJob({ queue });
  await backend.add(job);
  await backend.add(job);
  expect(await messagesIn(queue)).toBe(1);
  expect(await backend.watch({ queue }).wait({ max: 50, ms: 5_000, signal: never })).toBe(true);
  expect(await messagesIn(queue)).toBe(0);
});

it('adds the job and reports the error when the message can not be sent', async () => {
  const errors: unknown[] = [];
  const client = clientFailingOn('SendMessageCommand');
  const wakeUp = sqsWakeUp({ client, queueUrl, onError: (error) => errors.push(error) });
  const backend = dynamoBackend({ client: dynamo, table, wakeUp });
  const job = newJob({ queue: await makeQueue() });
  expect(await backend.add(job)).toMatchObject({ created: true });
  expect(await backend.get(job)).toMatchObject({ state: 'waiting' });
  expect(errors).toMatchObject([{ message: 'SendMessageCommand failed' }]);
});

it('wakes the worker and logs the error when the message can not be deleted', async () => {
  const log = vi.spyOn(console, 'error').mockImplementation(() => {});
  const queue = await makeQueue();
  const wakeUp = sqsWakeUp({ client: clientFailingOn('DeleteMessageBatchCommand'), queueUrl });
  await wakeUp.ring({ queue });
  expect(await wakeUp.watch({ queue }).wait({ max: 1, ms: 5_000, signal: never })).toBe(true);
  expect(log).toHaveBeenCalledOnce();
  log.mockRestore();
});

it('stops waiting for messages when it is aborted', async () => {
  const watcher = openBackend().watch({ queue: await makeQueue() });
  expect(await watcher.wait({ max: 1, ms: 900, signal: AbortSignal.abort() })).toBe(false);
  const startedAt = Date.now();
  expect(await watcher.wait({ max: 1, ms: 20_000, signal: AbortSignal.timeout(200) })).toBe(false);
  expect(Date.now() - startedAt).toBeLessThan(2_000);
});

it('rejects when the SQS queue does not exist', async () => {
  const watcher = openBackend().watch({ queue: 'missing' });
  await expect(watcher.wait({ max: 1, ms: 1_000, signal: never })).rejects.toThrow();
});

it('starts a delayed job on time, and a job another process adds at once', async () => {
  const queue = await makeQueue();
  const idleWait = { minMs: 20_000, maxMs: 20_000 };
  const kiq = createKiq({ backend: openBackend(), idleWait });
  const startedAt: Record<string, number> = {};
  const handler = async (name: string) => {
    startedAt[name] = Date.now();
  };
  const task = kiq.task('t', { queue }, handler);
  const producer = createKiq({ backend: openBackend() }).task('t', { queue }, handler);
  const at = Date.now();
  await task.kiq('delayed', { delay: 2_500 });
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  await expect.poll(() => startedAt['delayed'], { timeout: 10_000 }).toBeDefined();
  expect((startedAt['delayed'] ?? 0) - at - 2_500).toBeLessThan(500);
  const addedAt = Date.now();
  await producer.kiq('waiting');
  await expect.poll(() => startedAt['waiting'], { timeout: 10_000 }).toBeDefined();
  expect((startedAt['waiting'] ?? 0) - addedAt).toBeLessThan(1_000);
  await worker.close();
});

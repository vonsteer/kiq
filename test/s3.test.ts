import { randomUUID } from 'node:crypto';
import { CreateTableCommand, DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { CreateBucketCommand, ListObjectsV2Command, S3Client } from '@aws-sdk/client-s3';
import { CreateQueueCommand, SQSClient } from '@aws-sdk/client-sqs';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { tableDefinition } from '../src/backends/dynamodb/index.js';
import { sqsBackend } from '../src/backends/sqs/index.js';
import { createKiq } from '../src/kiq.js';
import { s3Payloads } from '../src/payloads/s3.js';
import { aws } from './env.js';

const suffix = randomUUID();
const table = `kiq-s3-${suffix}`;
const bucket = `kiq-${suffix}`;
const queue = `q-${suffix}`;
const dynamo = new DynamoDBClient(aws);
const sqs = new SQSClient(aws);
const s3 = new S3Client({ ...aws, forcePathStyle: true });

beforeAll(async () => {
  await dynamo.send(new CreateTableCommand(tableDefinition(table)));
  await sqs.send(new CreateQueueCommand({ QueueName: queue }));
  await s3.send(new CreateBucketCommand({ Bucket: bucket }));
});
afterAll(() => {
  dynamo.destroy();
  sqs.destroy();
  s3.destroy();
});

it('sends a 2 MB payload through SQS and returns a 2 MB result', async () => {
  const queueUrl = (name: string) => `${aws.endpoint}/${aws.credentials.accessKeyId}/${name}`;
  const kiq = createKiq({
    backend: sqsBackend({ sqs, dynamo, table, queueUrl, waitTimeSeconds: 1 }),
    payloadStore: s3Payloads({ client: s3, bucket }),
  });
  const text = 'é'.repeat(1_000_000);
  let received = '';
  const task = kiq.task('big', { queue }, async (data: { text: string }) => {
    received = data.text;
    return data.text;
  });
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();
  const handle = await task.kiq({ text });
  const result = await handle.result({ timeout: 20_000, pollMs: 50 });
  await worker.close();

  expect(received === text).toBe(true);
  expect(result === text).toBe(true);
  const { Contents = [] } = await s3.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: 'kiq/' }));
  expect(Contents).toHaveLength(2);
});

it('rejects for a payload that does not exist', async () => {
  await expect(s3Payloads({ client: s3, bucket }).get({ key: 'missing' })).rejects.toThrow();
});

it('rejects for a reply without a body', async () => {
  const empty = new S3Client({ ...aws, forcePathStyle: true });
  empty.middlewareStack.add(() => async () => ({ output: { $metadata: {} }, response: {} }), {
    step: 'initialize',
  });
  await expect(s3Payloads({ client: empty, bucket }).get({ key: 'a' })).rejects.toMatchObject({
    code: 'KIQ_CORRUPT_JOB',
  });
  empty.destroy();
});

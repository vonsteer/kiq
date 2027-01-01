import { randomUUID } from 'node:crypto';
import {
  CreateTableCommand,
  DescribeTimeToLiveCommand,
  DynamoDBClient,
  UpdateTimeToLiveCommand,
} from '@aws-sdk/client-dynamodb';
import { CreateBucketCommand, GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import {
  CreateQueueCommand,
  DeleteMessageCommand,
  type Message,
  ReceiveMessageCommand,
  SendMessageCommand,
  SQSClient,
} from '@aws-sdk/client-sqs';
import { DynamoDBDocumentClient, PutCommand, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { beforeAll, describe, expect, it } from 'vitest';
import { tableDefinition, ttlAttribute } from '../src/backends/sqs/dynamodb.js';
import { jobsQueueAttributes } from '../src/backends/sqs/index.js';
import { aws } from './env.js';

const suffix = randomUUID();

describe('ministack DynamoDB', () => {
  const client = new DynamoDBClient(aws);
  const dynamo = DynamoDBDocumentClient.from(client);
  const TableName = `smoke-${suffix}`;

  beforeAll(async () => {
    await client.send(new CreateTableCommand(tableDefinition(TableName)));
    await dynamo.send(new PutCommand({ TableName, Item: { pk: 'a', sk: '1', version: 1 } }));
  });

  it('enables TTL', async () => {
    await client.send(
      new UpdateTimeToLiveCommand({
        TableName,
        TimeToLiveSpecification: { AttributeName: ttlAttribute, Enabled: true },
      }),
    );
    const ttl = await client.send(new DescribeTimeToLiveCommand({ TableName }));
    expect(ttl.TimeToLiveDescription?.AttributeName).toBe(ttlAttribute);
  });

  it('rejects an update with a stale version', async () => {
    const bump = new UpdateCommand({
      TableName,
      Key: { pk: 'a', sk: '1' },
      UpdateExpression: 'SET version = :next',
      ConditionExpression: 'version = :seen',
      ExpressionAttributeValues: { ':next': 2, ':seen': 1 },
    });
    await dynamo.send(bump);
    await expect(dynamo.send(bump)).rejects.toMatchObject({ name: 'ConditionalCheckFailedException' });
  });
});

describe('ministack SQS', () => {
  const sqs = new SQSClient(aws);
  let QueueUrl = '';

  beforeAll(async () => {
    const command = new CreateQueueCommand({
      QueueName: `smoke-${suffix}.fifo`,
      Attributes: jobsQueueAttributes,
    });
    QueueUrl = (await sqs.send(command)).QueueUrl ?? '';
  });

  it('drops a duplicate, and holds a group back while one of its messages is out', async () => {
    const send = (MessageBody: string) =>
      sqs.send(
        new SendMessageCommand({
          ...{ QueueUrl, MessageBody },
          ...{ MessageGroupId: 'group', MessageDeduplicationId: MessageBody },
        }),
      );
    for (const body of ['first', 'first', 'second']) await send(body);
    const receive = async (): Promise<Message[]> =>
      (await sqs.send(new ReceiveMessageCommand({ QueueUrl, VisibilityTimeout: 30 }))).Messages ?? [];
    const [first] = await receive();
    expect(first?.Body).toBe('first');
    expect(await receive()).toEqual([]);
    await sqs.send(new DeleteMessageCommand({ QueueUrl, ReceiptHandle: first?.ReceiptHandle }));
    expect(await receive()).toMatchObject([{ Body: 'second' }]);
  });
});

describe('ministack S3', () => {
  it('stores and returns an object', async () => {
    const s3 = new S3Client({ ...aws, forcePathStyle: true });
    const Bucket = `smoke-${suffix}`;
    await s3.send(new CreateBucketCommand({ Bucket }));
    await s3.send(new PutObjectCommand({ Bucket, Key: 'kiq/a', Body: 'payload' }));
    const object = await s3.send(new GetObjectCommand({ Bucket, Key: 'kiq/a' }));
    expect(await object.Body?.transformToString()).toBe('payload');
  });
});

import { randomUUID } from 'node:crypto';
import {
  CreateTableCommand,
  DescribeTimeToLiveCommand,
  DynamoDBClient,
  UpdateTimeToLiveCommand,
} from '@aws-sdk/client-dynamodb';
import { CreateBucketCommand, GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import {
  ChangeMessageVisibilityCommand,
  CreateQueueCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
  SQSClient,
} from '@aws-sdk/client-sqs';
import { DynamoDBDocumentClient, PutCommand, QueryCommand, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { beforeAll, describe, expect, it } from 'vitest';
import { aws } from './env.js';

const suffix = randomUUID();

describe('ministack DynamoDB', () => {
  const client = new DynamoDBClient(aws);
  const dynamo = DynamoDBDocumentClient.from(client);
  const TableName = `smoke-${suffix}`;
  const gsis = ['gsi1', 'gsi2', 'gsi3'];

  beforeAll(async () => {
    await client.send(
      new CreateTableCommand({
        TableName,
        BillingMode: 'PAY_PER_REQUEST',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: ['pk', ...gsis.flatMap((gsi) => [`${gsi}pk`, `${gsi}sk`])].map((name) => ({
          AttributeName: name,
          AttributeType: name.endsWith('sk') ? 'N' : 'S',
        })),
        GlobalSecondaryIndexes: gsis.map((gsi) => ({
          IndexName: gsi,
          KeySchema: [
            { AttributeName: `${gsi}pk`, KeyType: 'HASH' },
            { AttributeName: `${gsi}sk`, KeyType: 'RANGE' },
          ],
          Projection: { ProjectionType: 'ALL' },
        })),
      }),
    );
    for (const [pk, runAt] of [
      ['b', 2],
      ['a', 1],
      ['c', 9],
    ] as const) {
      await dynamo.send(
        new PutCommand({ TableName, Item: { pk, version: 1, gsi1pk: 'q#p0', gsi1sk: runAt } }),
      );
    }
  });

  it('enables TTL', async () => {
    await client.send(
      new UpdateTimeToLiveCommand({
        TableName,
        TimeToLiveSpecification: { AttributeName: 'expiresAt', Enabled: true },
      }),
    );
    const ttl = await client.send(new DescribeTimeToLiveCommand({ TableName }));
    expect(ttl.TimeToLiveDescription?.AttributeName).toBe('expiresAt');
  });

  it('queries a sparse GSI by range in sort key order', async () => {
    const found = await dynamo.send(
      new QueryCommand({
        TableName,
        IndexName: 'gsi1',
        KeyConditionExpression: 'gsi1pk = :pk AND gsi1sk <= :now',
        ExpressionAttributeValues: { ':pk': 'q#p0', ':now': 5 },
      }),
    );
    expect(found.Items?.map((item) => item['pk'])).toEqual(['a', 'b']);
  });

  it('rejects an update with a stale version', async () => {
    const bump = new UpdateCommand({
      TableName,
      Key: { pk: 'a' },
      UpdateExpression: 'SET version = :next REMOVE gsi1pk',
      ConditionExpression: 'version = :seen',
      ExpressionAttributeValues: { ':next': 2, ':seen': 1 },
    });
    await dynamo.send(bump);
    await expect(dynamo.send(bump)).rejects.toMatchObject({ name: 'ConditionalCheckFailedException' });
  });
});

describe('ministack SQS', () => {
  it('hides and shows a message through its visibility timeout', async () => {
    const sqs = new SQSClient(aws);
    const { QueueUrl } = await sqs.send(new CreateQueueCommand({ QueueName: `smoke-${suffix}` }));
    const receive = () =>
      sqs.send(new ReceiveMessageCommand({ QueueUrl, VisibilityTimeout: 30, WaitTimeSeconds: 1 }));
    await sqs.send(new SendMessageCommand({ QueueUrl, MessageBody: 'hello' }));

    const first = (await receive()).Messages?.[0];
    expect(first?.Body).toBe('hello');
    expect((await receive()).Messages ?? []).toEqual([]);

    await sqs.send(
      new ChangeMessageVisibilityCommand({
        QueueUrl,
        ReceiptHandle: first?.ReceiptHandle,
        VisibilityTimeout: 0,
      }),
    );
    expect((await receive()).Messages?.[0]?.MessageId).toBe(first?.MessageId);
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

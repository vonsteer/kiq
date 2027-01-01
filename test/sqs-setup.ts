import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import {
  CreateTableCommand,
  DeleteTableCommand,
  DynamoDBClient,
  waitUntilTableExists,
} from '@aws-sdk/client-dynamodb';
import { CreateTopicCommand, DeleteTopicCommand, SNSClient } from '@aws-sdk/client-sns';
import { CreateQueueCommand, GetQueueAttributesCommand, SQSClient } from '@aws-sdk/client-sqs';
import { type DynamoTrackingOptions, dynamoTracking, tableDefinition } from '@vonsteer/kiq/dynamodb';
import { snsEvents } from '@vonsteer/kiq/sns';
import { jobsQueueAttributes, type SqsBackendOptions } from '@vonsteer/kiq/sqs';
import { aws, isRealAws, snsArn, sqsUrl } from './env.ts';

/** How long AWS may take before a new queue answers. */
const NEW_QUEUE_MS = isRealAws ? 1_000 : 0;

export interface AwsSetup {
  options: SqsBackendOptions;
  tracking: DynamoTrackingOptions;
  sqs: SQSClient;
  dynamo: DynamoDBClient;
  sns: SNSClient;
  topicArn: string;
  table: string;
  /** Creates the table, the delays queue and the topic. */
  create(): Promise<void>;
  /** Creates a FIFO queue for each priority level. */
  createQueue(queue: string, levels?: number): Promise<void>;
  /** Messages in the SQS queue, also the ones that are hidden or delayed. */
  messagesIn(url: string): Promise<number>;
  close(): Promise<void>;
}

/** Receives for at most 1 s on the emulator, so that tests close fast. */
export function createSqsClient(): SQSClient {
  const client = new SQSClient(aws);
  if (isRealAws) return client;
  client.middlewareStack.add(
    (next) => (args) => {
      if ('WaitTimeSeconds' in args.input) args.input.WaitTimeSeconds = 1;
      return next(args);
    },
    { step: 'initialize' },
  );
  return client;
}

/** Every kiq queue has a FIFO queue of its own. Processes that use the same name share everything. */
export function connectAws(name: string): AwsSetup {
  const sqs = createSqsClient();
  const dynamo = new DynamoDBClient(aws);
  const sns = new SNSClient(aws);
  const urlOf = (queue: string): string => `${sqsUrl}/${queue}`;
  const table = `kiq-test-${name}`;
  const tracking = { client: dynamo, table, keepCounts: true };
  const topicArn = `${snsArn}:${table}.fifo`;
  const delays = `kiq-test-delays-${name}`;
  const jobsUrl = (queue: string, level = 0): string => urlOf(`${nameOf(queue, level)}.fifo`);
  return {
    options: {
      client: sqs,
      jobsUrl,
      delaysUrl: urlOf(delays),
      tracking: dynamoTracking(tracking),
      events: snsEvents({ client: sns, sqs, topicArn, queuePrefix: 'kiq-test-events-' }),
    },
    ...{ tracking, sqs, dynamo, sns, topicArn, table },
    async create() {
      await dynamo.send(new CreateTableCommand(tableDefinition(table, { keepCounts: true })));
      await sqs.send(new CreateQueueCommand({ QueueName: delays }));
      await sns.send(new CreateTopicCommand({ Name: `${table}.fifo`, Attributes: { FifoTopic: 'true' } }));
      await waitUntilTableExists({ client: dynamo, minDelay: 1, maxWaitTime: 60 }, { TableName: table });
    },
    async createQueue(queue, levels = 1) {
      for (let level = 0; level < levels; level++) {
        const QueueName = `${nameOf(queue, level)}.fifo`;
        await sqs.send(new CreateQueueCommand({ QueueName, Attributes: jobsQueueAttributes }));
      }
      await sleep(NEW_QUEUE_MS);
    },
    async messagesIn(url) {
      const command = new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ['All'] });
      const { Attributes = {} } = await sqs.send(command);
      return (
        Number(Attributes.ApproximateNumberOfMessages) +
        Number(Attributes.ApproximateNumberOfMessagesNotVisible) +
        Number(Attributes.ApproximateNumberOfMessagesDelayed)
      );
    },
    async close() {
      await dynamo.send(new DeleteTableCommand({ TableName: table }));
      await sns.send(new DeleteTopicCommand({ TopicArn: topicArn }));
      sns.destroy();
      sqs.destroy();
      dynamo.destroy();
    },
  };
}

function nameOf(queue: string, level: number): string {
  return level === 0 ? `kiq-test-${queue}` : `kiq-test-${queue}-${level}`;
}

export async function setUpAws(): Promise<AwsSetup> {
  const setup = connectAws(randomUUID());
  await setup.create();
  return setup;
}

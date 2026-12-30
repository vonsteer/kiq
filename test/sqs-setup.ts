import { randomUUID } from 'node:crypto';
import { CreateTableCommand, DeleteTableCommand, DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { CreateQueueCommand, GetQueueAttributesCommand, SQSClient } from '@aws-sdk/client-sqs';
import { jobsQueueAttributes, type SqsBackendOptions, tableDefinition } from '@vonsteer/kiq/sqs';
import { aws } from './env.ts';

export interface AwsSetup {
  options: SqsBackendOptions & Required<Pick<SqsBackendOptions, 'tracking'>>;
  sqs: SQSClient;
  dynamo: DynamoDBClient;
  table: string;
  /** Creates the table and the delays queue. */
  create(): Promise<void>;
  /** Creates a FIFO queue for each priority level. */
  createQueue(queue: string, levels?: number): Promise<void>;
  /** Messages in the SQS queue, also the ones that are hidden or delayed. */
  messagesIn(url: string): Promise<number>;
  close(): Promise<void>;
}

/** Every kiq queue has a FIFO queue of its own. Processes that use the same name share everything. */
export function connectAws(name: string): AwsSetup {
  const sqs = new SQSClient(aws);
  const dynamo = new DynamoDBClient(aws);
  const urlOf = (queue: string): string => `${aws.endpoint}/${aws.credentials.accessKeyId}/${queue}`;
  const table = `kiq-${name}`;
  const delays = `kiq-delays-${name}`;
  const jobsUrl = (queue: string, level = 0): string => urlOf(`${nameOf(queue, level)}.fifo`);
  return {
    options: { client: sqs, jobsUrl, delaysUrl: urlOf(delays), tracking: { client: dynamo, table } },
    ...{ sqs, dynamo, table },
    async create() {
      await dynamo.send(new CreateTableCommand(tableDefinition(table)));
      await sqs.send(new CreateQueueCommand({ QueueName: delays }));
    },
    async createQueue(queue, levels = 1) {
      for (let level = 0; level < levels; level++) {
        const QueueName = `${nameOf(queue, level)}.fifo`;
        await sqs.send(new CreateQueueCommand({ QueueName, Attributes: jobsQueueAttributes }));
      }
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
      sqs.destroy();
      dynamo.destroy();
    },
  };
}

function nameOf(queue: string, level: number): string {
  return level === 0 ? queue : `${queue}-${level}`;
}

export async function setUpAws(): Promise<AwsSetup> {
  const setup = connectAws(randomUUID());
  await setup.create();
  return setup;
}

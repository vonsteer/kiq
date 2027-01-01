import { randomUUID } from 'node:crypto';
import { type SNSClient, SubscribeCommand, UnsubscribeCommand } from '@aws-sdk/client-sns';
import {
  CreateQueueCommand,
  DeleteMessageBatchCommand,
  DeleteQueueCommand,
  ReceiveMessageCommand,
  type SQSClient,
  TagQueueCommand,
} from '@aws-sdk/client-sqs';
import { skipCorrupt } from '../../codec.js';
import { sleep } from '../../timers.js';
import { aliveTag, HEARTBEAT_MS, removeDeadInboxes } from './sns-cleanup.js';
import { decodeBatch, type QueueMessage } from './sns-publisher.js';

export interface InboxOptions {
  client: SNSClient;
  sqs: SQSClient;
  topicArn: string;
  queuePrefix: string;
  onEvent: (event: QueueMessage) => void;
  /** Runs once if events stop coming after `ready`. */
  onLost: () => void;
}

export interface Inbox {
  /** Rejects if the queue can't be created, subscribed or read. */
  readonly ready: Promise<void>;
  /** Resolves when the queue is deleted. */
  close(): Promise<void>;
}

const RETENTION_SECONDS = '60';
const WAIT_SECONDS = 20;
const LOST_WAIT_MS = 1_000;

/** Creates an SQS queue for this process, subscribes it to the topic and reads it until `close`. */
export function openInbox(options: InboxOptions): Inbox {
  const { client, sqs, topicArn, queuePrefix, onEvent, onLost } = options;
  const closed = new AbortController();
  const { signal } = closed;
  const name = `${queuePrefix}${randomUUID()}.fifo`;
  const queueArn = [...topicArn.split(':').slice(0, 5), name].join(':').replace(':sns:', ':sqs:');
  let url: string | undefined;
  let subscriptionArn: string | undefined;

  async function open(): Promise<void> {
    const Attributes = {
      FifoQueue: 'true',
      MessageRetentionPeriod: RETENTION_SECONDS,
      Policy: policy({ queueArn, topicArn }),
    };
    const created = await sqs.send(new CreateQueueCommand({ QueueName: name, Attributes, tags: aliveTag() }));
    url = created.QueueUrl;
    await removeDeadInboxes({ ...options, urlOf: (other) => `${url}`.replace(name, other) });
    const subscribed = await client.send(
      new SubscribeCommand({
        TopicArn: topicArn,
        Protocol: 'sqs',
        Endpoint: queueArn,
        Attributes: { RawMessageDelivery: 'true' },
        ReturnSubscriptionArn: true,
      }),
    );
    subscriptionArn = subscribed.SubscriptionArn;
    await receive(0);
  }

  async function receive(WaitTimeSeconds: number): Promise<void> {
    const { Messages = [] } = await sqs.send(
      new ReceiveMessageCommand({ QueueUrl: url, WaitTimeSeconds, MaxNumberOfMessages: 10 }),
      { abortSignal: signal },
    );
    if (signal.aborted || Messages.length === 0) return;
    for (const event of Messages.flatMap(({ Body }) => skipCorrupt(() => decodeBatch(Body)).flat())) {
      onEvent(event);
    }
    const Entries = Messages.map(({ ReceiptHandle }, index) => ({ Id: `${index}`, ReceiptHandle }));
    await sqs.send(new DeleteMessageBatchCommand({ QueueUrl: url, Entries }));
  }

  async function remove(): Promise<void> {
    await Promise.allSettled([
      subscriptionArn && client.send(new UnsubscribeCommand({ SubscriptionArn: subscriptionArn })),
      url && sqs.send(new DeleteQueueCommand({ QueueUrl: url })),
    ]);
  }

  async function read(): Promise<void> {
    const heartbeat = setInterval(() => {
      void Promise.allSettled([sqs.send(new TagQueueCommand({ QueueUrl: url, Tags: aliveTag() }))]);
    }, HEARTBEAT_MS);
    try {
      while (!signal.aborted) await receive(WAIT_SECONDS);
    } catch {
      await sleep(LOST_WAIT_MS, signal);
    } finally {
      clearInterval(heartbeat);
    }
  }

  const ready = open();
  const done = ready
    .then(read)
    .then(remove, remove)
    .then(() => (signal.aborted ? undefined : onLost()));

  return {
    ready,
    close() {
      closed.abort();
      return done;
    },
  };
}

function policy({ queueArn, topicArn }: { queueArn: string; topicArn: string }): string {
  return JSON.stringify({
    Version: '2012-10-17',
    Statement: [
      {
        Effect: 'Allow',
        Principal: { Service: 'sns.amazonaws.com' },
        Action: 'sqs:SendMessage',
        Resource: queueArn,
        Condition: { ArnEquals: { 'aws:SourceArn': topicArn } },
      },
    ],
  });
}

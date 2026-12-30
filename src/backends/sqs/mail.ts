import {
  ChangeMessageVisibilityCommand,
  DeleteMessageBatchCommand,
  type DeleteMessageBatchRequestEntry,
  SendMessageBatchCommand,
  type SendMessageBatchRequestEntry,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import { createBatcher } from './batcher.js';
import { encodeMessage, hashOf, type Message } from './message.js';

export interface Receipt {
  url: string;
  handle: string;
}

export interface Mail {
  /** Sends a message to the queue its worker reads, or to the delays queue if it is too early. */
  send(message: Message): Promise<void>;
  delete(receipt: Receipt): Promise<void>;
  hide(args: { receipt: Receipt; ms: number }): Promise<void>;
}

const MAX_DELAY_SECONDS = 900;
const SEND_LINGER_MS = 5;
const DELETE_LINGER_MS = 25;

type Batcher<Entry> = (entry: Entry, bytes?: number) => Promise<void>;

export function createMail(args: {
  client: SQSClient;
  jobsUrl: (job: { queue: string; priority: number }) => string;
  delaysUrl: string;
}): Mail {
  const { client, jobsUrl, delaysUrl } = args;

  const senderFor = perUrl((QueueUrl) =>
    createBatcher<Omit<SendMessageBatchRequestEntry, 'Id'>>({
      lingerMs: SEND_LINGER_MS,
      send: (Entries) => client.send(new SendMessageBatchCommand({ QueueUrl, Entries })),
    }),
  );
  const deleterFor = perUrl((QueueUrl) =>
    createBatcher<Omit<DeleteMessageBatchRequestEntry, 'Id'>>({
      lingerMs: DELETE_LINGER_MS,
      send: (Entries) => client.send(new DeleteMessageBatchCommand({ QueueUrl, Entries })),
    }),
  );

  return {
    send(message) {
      const MessageBody = encodeMessage(message);
      const bytes = Buffer.byteLength(MessageBody);
      const waitMs = message.runAt - Date.now();
      if (waitMs > 0) {
        const DelaySeconds = Math.min(Math.floor(waitMs / 1_000), MAX_DELAY_SECONDS);
        return senderFor(delaysUrl)({ MessageBody, DelaySeconds }, bytes);
      }
      return senderFor(jobsUrl(message))(
        { MessageBody, MessageGroupId: hashOf(message), MessageDeduplicationId: message.dedupeKey },
        bytes,
      );
    },

    delete: ({ url, handle }) => deleterFor(url)({ ReceiptHandle: handle }),

    async hide({ receipt, ms }) {
      await client.send(
        new ChangeMessageVisibilityCommand({
          QueueUrl: receipt.url,
          ReceiptHandle: receipt.handle,
          VisibilityTimeout: Math.ceil(ms / 1_000),
        }),
      );
    },
  };
}

function perUrl<Entry>(create: (url: string) => Batcher<Entry>): (url: string) => Batcher<Entry> {
  const batchers = new Map<string, Batcher<Entry>>();
  return (url) => {
    const batcher = batchers.get(url) ?? create(url);
    batchers.set(url, batcher);
    return batcher;
  };
}

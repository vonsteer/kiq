import {
  ChangeMessageVisibilityBatchCommand,
  type ChangeMessageVisibilityBatchRequestEntry,
  DeleteMessageBatchCommand,
  type DeleteMessageBatchRequestEntry,
  SendMessageBatchCommand,
  type SendMessageBatchRequestEntry,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import type { JobRecord } from '../../types.js';
import { createBatcher } from './batcher.js';
import { encodeDeadLetter, encodeMessage, failureKey, groupOf, hashOf, type Message } from './message.js';

export interface Receipt {
  url: string;
  handle: string;
}

export interface Mail {
  /** Sends a message to the queue its worker reads, or to the delays queue if it is too early. */
  send(message: Message, group?: string): Promise<void>;
  /** Sends a failed job to its dead-letter queue, if it has one. */
  bury(failed: { job: JobRecord; error: string; kind: Message['kind'] }): Promise<void>;
  delete(receipt: Receipt): Promise<void>;
  hide(args: { receipt: Receipt; ms: number }): Promise<void>;
}

const MAX_DELAY_SECONDS = 900;
const SEND_LINGER_MS = 5;
const HIDE_LINGER_MS = 5;
const DELETE_LINGER_MS = 25;

type Batcher<Entry> = (entry: Entry, bytes?: number) => Promise<void>;

export function createMail(args: {
  client: SQSClient;
  jobsUrl: (job: { queue: string; priority: number }) => string;
  delaysUrl: string;
  deadLettersUrl: ((queue: string) => string) | undefined;
}): Mail {
  const { client, jobsUrl, delaysUrl, deadLettersUrl } = args;

  const senderFor = perUrl((QueueUrl) =>
    createBatcher<Omit<SendMessageBatchRequestEntry, 'Id'>>({
      lingerMs: SEND_LINGER_MS,
      send: (Entries) => client.send(new SendMessageBatchCommand({ QueueUrl, Entries })),
    }),
  );
  const hiderFor = perUrl((QueueUrl) =>
    createBatcher<Omit<ChangeMessageVisibilityBatchRequestEntry, 'Id'>>({
      lingerMs: HIDE_LINGER_MS,
      send: (Entries) => client.send(new ChangeMessageVisibilityBatchCommand({ QueueUrl, Entries })),
    }),
  );
  const deleterFor = perUrl((QueueUrl) =>
    createBatcher<Omit<DeleteMessageBatchRequestEntry, 'Id'>>({
      lingerMs: DELETE_LINGER_MS,
      send: (Entries) => client.send(new DeleteMessageBatchCommand({ QueueUrl, Entries })),
    }),
  );

  function sendNow(args: {
    url: string;
    group: string;
    dedupeKey: string;
    MessageBody: string;
  }): Promise<void> {
    const { url, group, dedupeKey, MessageBody } = args;
    return senderFor(url)(
      { MessageBody, MessageGroupId: group, MessageDeduplicationId: dedupeKey },
      Buffer.byteLength(MessageBody),
    );
  }

  return {
    send(message, group = groupOf(message)) {
      const MessageBody = encodeMessage(message);
      const waitMs = message.runAt - Date.now();
      if (waitMs > 0) {
        const DelaySeconds = Math.min(Math.floor(waitMs / 1_000), MAX_DELAY_SECONDS);
        return senderFor(delaysUrl)({ MessageBody, DelaySeconds }, Buffer.byteLength(MessageBody));
      }
      return sendNow({ url: jobsUrl(message), group, dedupeKey: message.dedupeKey, MessageBody });
    },

    async bury(failed) {
      if (!deadLettersUrl) return;
      const { job, kind } = failed;
      const dedupeKey = failureKey(job);
      const group = kind === 'tracked' ? dedupeKey : hashOf(job);
      const url = deadLettersUrl(job.queue);
      await sendNow({ url, group, dedupeKey, MessageBody: encodeDeadLetter(failed) });
    },

    delete: ({ url, handle }) => deleterFor(url)({ ReceiptHandle: handle }),

    hide: ({ receipt: { url, handle }, ms }) =>
      hiderFor(url)({ ReceiptHandle: handle, VisibilityTimeout: Math.ceil(ms / 1_000) }),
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

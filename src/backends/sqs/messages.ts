import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import { parseJson, readObject, readString } from '../../codec.js';
import type { JobRef } from '../../types.js';

export interface ReceivedMessage {
  receiptHandle: string;
  body: unknown;
}

interface MessageRef {
  queue: string;
  receiptHandle: string;
}

export interface Messages {
  send(args: { job: JobRef; runAt: number }): Promise<void>;
  receive(args: {
    queue: string;
    max: number;
    leaseMs: number;
    signal?: AbortSignal;
  }): Promise<ReceivedMessage[]>;
  hide(args: MessageRef & { until: number; receivedAt: number }): Promise<void>;
  remove(args: MessageRef): Promise<void>;
}

const MAX_MESSAGES = 10;
const MAX_DELAY_SECONDS = 900;
const MAX_VISIBILITY_SECONDS = 43_200;
const MAX_HIDDEN_MS = MAX_VISIBILITY_SECONDS * 1_000 - 60_000;

export function createMessages(args: {
  sqs: SQSClient;
  queueUrl: (queue: string) => string;
  waitTimeSeconds: number;
}): Messages {
  const { sqs, queueUrl, waitTimeSeconds } = args;

  return {
    async send({ job: { queue, id }, runAt }) {
      await sqs.send(
        new SendMessageCommand({
          QueueUrl: queueUrl(queue),
          MessageBody: JSON.stringify({ queue, id }),
          DelaySeconds: Math.min(secondsUntil(runAt), MAX_DELAY_SECONDS),
        }),
      );
    },

    async receive({ queue, max, leaseMs, signal }) {
      const command = new ReceiveMessageCommand({
        QueueUrl: queueUrl(queue),
        MaxNumberOfMessages: Math.min(max, MAX_MESSAGES),
        WaitTimeSeconds: waitTimeSeconds,
        VisibilityTimeout: Math.min(Math.ceil(leaseMs / 1_000), MAX_VISIBILITY_SECONDS),
      });
      if (signal?.aborted) return [];
      try {
        const { Messages = [] } = await sqs.send(command, signal ? { abortSignal: signal } : {});
        return Messages.map(decodeMessage);
      } catch (error) {
        if (signal?.aborted) return [];
        throw error;
      }
    },

    async hide({ queue, receiptHandle, until, receivedAt }) {
      const command = new ChangeMessageVisibilityCommand({
        QueueUrl: queueUrl(queue),
        ReceiptHandle: receiptHandle,
        VisibilityTimeout: secondsUntil(Math.min(until, receivedAt + MAX_HIDDEN_MS)),
      });
      await unlessAlreadyVisible(sqs.send(command));
    },

    async remove({ queue, receiptHandle }) {
      await sqs.send(new DeleteMessageCommand({ QueueUrl: queueUrl(queue), ReceiptHandle: receiptHandle }));
    },
  };
}

export function decodeRef(body: unknown): JobRef {
  const fields = readObject(parseJson(body), 'message body');
  return { queue: readString(fields, 'queue'), id: readString(fields, 'id') };
}

function decodeMessage(raw: unknown): ReceivedMessage {
  const message = readObject(raw, 'message');
  return { receiptHandle: readString(message, 'ReceiptHandle'), body: message['Body'] };
}

function secondsUntil(time: number): number {
  return Math.max(0, Math.ceil((time - Date.now()) / 1_000));
}

async function unlessAlreadyVisible(request: Promise<unknown>): Promise<void> {
  try {
    await request;
  } catch (error) {
    if (!(error instanceof Error && error.name === 'MessageNotInflight')) throw error;
  }
}

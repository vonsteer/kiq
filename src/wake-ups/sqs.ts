import {
  DeleteMessageBatchCommand,
  type Message,
  ReceiveMessageCommand,
  SendMessageCommand,
  type SQSClient,
} from '@aws-sdk/client-sqs';
import { sleep } from '../timers.js';
import type { WakeUp } from '../types.js';

export interface SqsWakeUpOptions {
  client: SQSClient;
  /** Every kiq queue needs its own standard SQS queue. */
  queueUrl: (queue: string) => string;
  /** Called when a message can't be sent or deleted. The job is safe, but may start later. */
  onError?: (error: unknown) => void;
}

const MAX_MESSAGES = 10;
const MAX_WAIT_SECONDS = 20;
const HIDE_SECONDS = 10;

/** Wakes workers through SQS. The messages only say that there is work, and the backend keeps the jobs. */
export function sqsWakeUp({ client, queueUrl, onError = logError }: SqsWakeUpOptions): WakeUp {
  async function deleteMessages(queue: string, messages: Message[]): Promise<void> {
    const Entries = messages.map(({ ReceiptHandle }, index) => ({ Id: String(index), ReceiptHandle }));
    await client.send(new DeleteMessageBatchCommand({ QueueUrl: queueUrl(queue), Entries })).catch(onError);
  }

  async function receive(args: {
    queue: string;
    max: number;
    seconds: number;
    signal: AbortSignal;
  }): Promise<Message[]> {
    const { queue, max, seconds, signal } = args;
    const command = new ReceiveMessageCommand({
      QueueUrl: queueUrl(queue),
      MaxNumberOfMessages: Math.min(max, MAX_MESSAGES),
      WaitTimeSeconds: Math.min(seconds, MAX_WAIT_SECONDS),
      VisibilityTimeout: HIDE_SECONDS,
    });
    try {
      const { Messages = [] } = await client.send(command, { abortSignal: signal });
      return Messages;
    } catch (error) {
      if (signal.aborted) return [];
      throw error;
    }
  }

  return {
    async ring({ queue }) {
      const command = new SendMessageCommand({ QueueUrl: queueUrl(queue), MessageBody: queue });
      await client.send(command).catch(onError);
    },

    watch: ({ queue }) => ({
      async wait({ max, ms, signal }) {
        const seconds = Math.floor(ms / 1_000);
        if (seconds === 0) {
          await sleep(ms, signal);
          return false;
        }
        const messages = await receive({ queue, max, seconds, signal });
        if (messages.length > 0) await deleteMessages(queue, messages);
        return messages.length > 0;
      },
      async close() {},
    }),
  };
}

function logError(error: unknown): void {
  console.error('kiq could not wake a worker through SQS', error);
}

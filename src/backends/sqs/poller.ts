import { ReceiveMessageCommand, type SQSClient, type Message as SqsMessage } from '@aws-sdk/client-sqs';
import { sleep } from '../../timers.js';

export interface Poller {
  /** Starts to receive, unless it already does. It stops by itself when nothing is wanted. */
  wake(): void;
  /** How long the open receive has waited for messages. */
  openMs(): number;
  stop(): Promise<void>;
}

const MAX_MESSAGES = 10;
const LONG_POLL_SECONDS = 20;
const STOP_GRACE_MS = 500;

/** Keeps at most one receive open on an SQS queue, because an idle queue costs as much as its open receives. */
export function createPoller(args: {
  client: SQSClient;
  url: string;
  /** How many messages there is room for now. */
  room(): number;
  visibilityMs(): number;
  onMessages(messages: { messages: SqsMessage[]; hiddenUntil: number }): void;
  onError(error: unknown): void;
}): Poller {
  const { client, url, room, visibilityMs, onMessages, onError } = args;
  let openedAt = 0;
  let polling: { done: Promise<void>; abort: AbortController } | undefined;

  async function receive(signal: AbortSignal): Promise<void> {
    const hiddenMs = visibilityMs();
    const command = new ReceiveMessageCommand({
      QueueUrl: url,
      MaxNumberOfMessages: Math.min(room(), MAX_MESSAGES),
      WaitTimeSeconds: LONG_POLL_SECONDS,
      VisibilityTimeout: Math.ceil(hiddenMs / 1_000),
      MessageSystemAttributeNames: ['ApproximateReceiveCount', 'SentTimestamp'],
    });
    openedAt = Date.now();
    const { Messages = [] } = await client.send(command, { abortSignal: signal });
    onMessages({ messages: Messages, hiddenUntil: Date.now() + hiddenMs });
  }

  async function poll(signal: AbortSignal): Promise<void> {
    try {
      while (room() > 0) await receive(signal);
      polling = undefined;
    } catch (error) {
      polling = undefined;
      if (!signal.aborted) onError(error);
    }
  }

  return {
    wake() {
      if (polling || room() === 0) return;
      const abort = new AbortController();
      polling = { abort, done: Promise.resolve() };
      polling.done = poll(abort.signal);
    },

    openMs: () => (polling ? Date.now() - openedAt : 0),

    async stop() {
      if (!polling) return;
      const { done, abort } = polling;
      await Promise.race([done, sleep(STOP_GRACE_MS)]);
      abort.abort();
      await done;
    },
  };
}

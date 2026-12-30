import { ReceiveMessageCommand, type SQSClient, type Message as SqsMessage } from '@aws-sdk/client-sqs';
import { startTimer } from '../../timers.js';

export interface Poller {
  /** Starts to receive, unless it already does. It stops by itself when nothing is wanted. */
  wake(): void;
  /** How long the open receive has waited for messages. */
  openMs(): number;
  /** Waits for the open receive. SQS would still answer an aborted one, and hide those messages for a whole lease. */
  stop(): Promise<void>;
}

const MAX_MESSAGES = 10;
const LONG_POLL_SECONDS = 10;
const STOP_LIMIT_MS = (LONG_POLL_SECONDS + 2) * 1_000;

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
  let polling: Promise<void> | undefined;
  let stopping: Promise<void> | undefined;
  let isWokenAgain = false;
  let abort = new AbortController();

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
      while (!stopping && room() > 0) await receive(signal);
    } catch (error) {
      if (!signal.aborted) onError(error);
    } finally {
      polling = undefined;
    }
  }

  function wake(): void {
    if (room() === 0) return;
    if (stopping) isWokenAgain = true;
    else polling ??= poll(abort.signal);
  }

  async function finish(open: Promise<void>): Promise<void> {
    isWokenAgain = false;
    const limit = startTimer(() => abort.abort(), STOP_LIMIT_MS);
    await open;
    clearTimeout(limit);
    abort = new AbortController();
    stopping = undefined;
    if (isWokenAgain) wake();
  }

  return {
    wake,

    openMs: () => (polling ? Date.now() - openedAt : 0),

    async stop() {
      if (polling) stopping ??= finish(polling);
      await stopping;
    },
  };
}

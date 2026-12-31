import { ReceiveMessageCommand, type SQSClient, type Message as SqsMessage } from '@aws-sdk/client-sqs';
import { startTimer } from '../../timers.js';

export interface Poller {
  /** Starts to receive, unless it already does. It stops by itself when nothing is wanted. */
  wake(): void;
  /** How long the last receive has waited for messages. */
  openMs(): number;
  /** Waits for the open receives. SQS would still answer an aborted one, and hide those messages for a whole lease. */
  stop(): Promise<void>;
}

const MAX_MESSAGES = 10;
const MAX_OPEN = 5;
const LONG_POLL_SECONDS = 10;
const STOP_LIMIT_MS = (LONG_POLL_SECONDS + 2) * 1_000;

/**
 * Keeps one receive open on a quiet SQS queue, because an idle queue costs as much as its open receives.
 * Each full answer adds one, and each other answer takes one away.
 */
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
  let open = 0;
  let target = 1;
  let asked = 0;
  const polls = new Set<Promise<void>>();
  let stopping: Promise<void> | undefined;
  let isWokenAgain = false;
  let abort = new AbortController();

  const free = (): number => Math.min(room() - asked, MAX_MESSAGES);

  async function receive({ max, signal }: { max: number; signal: AbortSignal }): Promise<void> {
    const hiddenMs = visibilityMs();
    const command = new ReceiveMessageCommand({
      QueueUrl: url,
      MaxNumberOfMessages: max,
      WaitTimeSeconds: LONG_POLL_SECONDS,
      VisibilityTimeout: Math.ceil(hiddenMs / 1_000),
      MessageSystemAttributeNames: ['ApproximateReceiveCount', 'SentTimestamp', 'MessageGroupId'],
    });
    openedAt = Date.now();
    asked += max;
    try {
      const { Messages = [] } = await client.send(command, { abortSignal: signal });
      target = Messages.length === max ? Math.min(target + 1, MAX_OPEN) : Math.max(target - 1, 1);
      onMessages({ messages: Messages, hiddenUntil: Date.now() + hiddenMs });
    } finally {
      asked -= max;
    }
  }

  async function poll(signal: AbortSignal): Promise<void> {
    open += 1;
    try {
      while (!stopping && open <= target && free() > 0) {
        await receive({ max: free(), signal });
        wake();
      }
    } catch (error) {
      target = 1;
      if (!signal.aborted) onError(error);
    } finally {
      open -= 1;
    }
  }

  function wake(): void {
    if (stopping) isWokenAgain ||= room() > 0;
    while (!stopping && open < target && free() > 0) {
      const polling = poll(abort.signal).finally(() => polls.delete(polling));
      polls.add(polling);
    }
  }

  async function finish(): Promise<void> {
    isWokenAgain = false;
    const limit = startTimer(() => abort.abort(), STOP_LIMIT_MS);
    await Promise.all(polls);
    clearTimeout(limit);
    abort = new AbortController();
    stopping = undefined;
    if (isWokenAgain) wake();
  }

  return {
    wake,

    openMs: () => (open > 0 ? Date.now() - openedAt : 0),

    async stop() {
      if (open > 0) stopping ??= finish();
      await stopping;
    },
  };
}

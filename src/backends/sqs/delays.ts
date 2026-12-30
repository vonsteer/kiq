import type { SQSClient, Message as SqsMessage } from '@aws-sdk/client-sqs';
import { sleep } from '../../timers.js';
import type { Mail } from './mail.js';
import { decodeMessage } from './message.js';
import { createPoller, type Poller } from './poller.js';

const VISIBILITY_MS = 30_000;
const PENDING_LIMIT = 100;

/**
 * Moves jobs from the delays queue to the queue of their workers when they are due.
 * SQS delays a message for 15 minutes at most, so a longer delay goes around more than once.
 */
export function createDelays(args: {
  client: SQSClient;
  url: string;
  mail: Mail;
  isWanted(): boolean;
  onError(error: unknown): void;
}): Pick<Poller, 'wake' | 'stop'> {
  const { client, url, mail, isWanted, onError } = args;
  const moving = new Set<Promise<void>>();

  async function move({ Body, ReceiptHandle = '' }: SqsMessage): Promise<void> {
    const message = decodeMessage(Body);
    const waitMs = message.runAt - Date.now();
    if (waitMs < 1_000) await sleep(Math.max(waitMs, 0) + 1);
    await mail.send(message);
    await mail.delete({ url, handle: ReceiptHandle });
  }

  const poller = createPoller({
    client,
    url,
    room: () => (isWanted() && moving.size < PENDING_LIMIT ? 10 : 0),
    visibilityMs: () => VISIBILITY_MS,
    onError,
    onMessages({ messages }) {
      for (const message of messages) {
        const moved = move(message)
          .catch(onError)
          .finally(() => moving.delete(moved));
        moving.add(moved);
      }
    },
  });

  return {
    wake: poller.wake,
    async stop() {
      await poller.stop();
      await Promise.all(moving);
    },
  };
}

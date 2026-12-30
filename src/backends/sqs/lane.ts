import type { SQSClient, Message as SqsMessage } from '@aws-sdk/client-sqs';
import type { Bell } from '../../bell.js';
import { startTimer } from '../../timers.js';
import type { Receipt } from './mail.js';
import { decodeMessage, type Message } from './message.js';
import { createPoller } from './poller.js';

/** A message that this process holds, until `hiddenUntil`. */
export interface Delivery {
  message: Message;
  receipt: Receipt;
  messageId: string;
  sentAt: number;
  receives: number;
  hiddenUntil: number;
}

/** Receives from one SQS queue, for every kiq queue that uses it. */
export interface Lane {
  take(args: { queue: string; max: number }): Delivery[];
  /** Receives while `waiting` runs. */
  receiveWhile<T>(want: { queue: string; max: number }, waiting: () => Promise<T>): Promise<T>;
  useLease(ms: number): void;
  stop(): Promise<void>;
}

const HELD_LIMIT = 10;
const DEFAULT_LEASE_MS = 30_000;

export function createLane(args: {
  client: SQSClient;
  url: string;
  bell: Bell;
  giveBack(delivery: Delivery): Promise<unknown>;
  onError(error: unknown): void;
}): Lane {
  const { client, url, bell, giveBack, onError } = args;
  const wants = new Set<{ queue: string; max: number }>();
  const held = new Set<Delivery>();
  let leaseMs = 0;

  function room(): number {
    if (held.size >= HELD_LIMIT) return 0;
    const free = new Map<string, number>();
    for (const { queue, max } of wants) free.set(queue, (free.get(queue) ?? 0) + max);
    for (const { message } of held) free.set(message.queue, (free.get(message.queue) ?? 0) - 1);
    return [...free.values()].reduce((total, count) => total + Math.max(count, 0), 0);
  }

  const visibilityMs = (): number => leaseMs || DEFAULT_LEASE_MS;

  /** Gives a message back long before its lease ends, so a worker that takes it can still extend it. */
  function hold(delivery: Delivery): void {
    held.add(delivery);
    startTimer(() => {
      if (!held.delete(delivery)) return;
      giveBack(delivery).catch(onError);
      poller.wake();
    }, visibilityMs() / 4);
    void bell.ring(delivery.message);
  }

  const poller = createPoller({
    client,
    url,
    room,
    visibilityMs,
    onError,
    onMessages({ messages, hiddenUntil }) {
      for (const message of messages) {
        try {
          hold(toDelivery({ message, url, hiddenUntil }));
        } catch (error) {
          onError(error);
        }
      }
    },
  });

  return {
    take({ queue, max }) {
      const taken = [...held].filter(({ message }) => message.queue === queue).slice(0, max);
      for (const delivery of taken) held.delete(delivery);
      poller.wake();
      return taken;
    },

    async receiveWhile(want, waiting) {
      wants.add(want);
      poller.wake();
      try {
        return await waiting();
      } finally {
        wants.delete(want);
      }
    },

    useLease(ms) {
      leaseMs = Math.max(leaseMs, ms);
    },

    async stop() {
      await poller.stop();
      const returned = [...held].map(giveBack);
      held.clear();
      await Promise.all(returned);
    },
  };
}

function toDelivery(args: { message: SqsMessage; url: string; hiddenUntil: number }): Delivery {
  const { message, url, hiddenUntil } = args;
  const { Body, ReceiptHandle = '', MessageId = '', Attributes = {} } = message;
  return {
    message: decodeMessage(Body),
    receipt: { url, handle: ReceiptHandle },
    messageId: MessageId,
    sentAt: Number(Attributes['SentTimestamp']),
    receives: Number(Attributes['ApproximateReceiveCount']),
    hiddenUntil,
  };
}

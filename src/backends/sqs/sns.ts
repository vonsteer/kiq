import type { SNSClient } from '@aws-sdk/client-sns';
import type { SQSClient } from '@aws-sdk/client-sqs';
import type { EventBus } from '../../types.js';
import { type Inbox, openInbox } from './sns-inbox.js';
import { createPublisher } from './sns-publisher.js';

export interface SnsEventsOptions {
  client: SNSClient;
  /** Creates, reads and deletes the temporary queue of a process that listens. */
  sqs: SQSClient;
  /** A FIFO topic, in the account and the region of `sqs`. */
  topicArn: string;
  /** The names of the temporary queues start with this, `kiq-events-` if left out. At most 39 characters. */
  queuePrefix?: string;
}

export interface SnsEvents extends EventBus {
  /** Deletes the temporary queue of this process. */
  close(): Promise<void>;
}

/** Sends events through an SNS topic to a temporary SQS queue for each process that listens. */
export function snsEvents({ queuePrefix = 'kiq-events-', ...options }: SnsEventsOptions): SnsEvents {
  const listeners = new Set<Parameters<EventBus['subscribe']>[0]>();
  const closing = new Set<Promise<void>>();
  let inbox: Inbox | undefined;

  function open(): Inbox {
    return openInbox({
      ...options,
      queuePrefix,
      onEvent({ queue, message }) {
        for (const listener of listeners) if (listener.queue === queue) listener.onMessage(message);
      },
      onLost() {
        inbox = undefined;
        const lost = [...listeners];
        listeners.clear();
        for (const listener of lost) listener.onLost();
      },
    });
  }

  function closeInbox(): void {
    if (!inbox) return;
    const closed = inbox.close().finally(() => closing.delete(closed));
    closing.add(closed);
    inbox = undefined;
  }

  return {
    publish: createPublisher(options),
    subscribe(listener) {
      listeners.add(listener);
      inbox ??= open();
      const close = (): void => {
        if (listeners.delete(listener) && listeners.size === 0) closeInbox();
      };
      const ready = inbox.ready.catch((error) => {
        close();
        throw error;
      });
      return { ready, close };
    },
    async close() {
      listeners.clear();
      closeInbox();
      await Promise.all(closing);
    },
  };
}

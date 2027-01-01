import { randomUUID } from 'node:crypto';
import { PublishCommand, type SNSClient } from '@aws-sdk/client-sns';
import { parseJson, readObject, readString } from '../../codec.js';
import { KiqCorruptJobError } from '../../errors.js';
import { sleep } from '../../timers.js';
import type { EventBus } from '../../types.js';

export interface QueueMessage {
  queue: string;
  message: string;
}

interface Batch {
  events: QueueMessage[];
  bytes: number;
}

const LINGER_MS = 500;
/** SNS and SQS charge for each 64 KB. */
const MAX_BATCH_BYTES = 60_000;

/** Sends the events of half a second as one message, and one message at a time to keep their order. */
export function createPublisher(args: { client: SNSClient; topicArn: string }): EventBus['publish'] {
  const { client, topicArn } = args;
  const MessageGroupId = randomUUID();
  let batch: Batch | undefined;
  let sent: Promise<void> = Promise.resolve();

  async function send(filling: Batch, before: Promise<void>): Promise<void> {
    await Promise.allSettled([before, sleep(LINGER_MS)]);
    if (batch === filling) batch = undefined;
    await client.send(
      new PublishCommand({
        TopicArn: topicArn,
        Message: JSON.stringify(filling.events),
        MessageGroupId,
        MessageDeduplicationId: randomUUID(),
      }),
    );
  }

  return ({ queue, message }) => {
    const event = { queue, message };
    const bytes = Buffer.byteLength(JSON.stringify(event));
    if (!batch || batch.bytes + bytes > MAX_BATCH_BYTES) {
      batch = { events: [], bytes: 0 };
      sent = send(batch, sent);
    }
    batch.events.push(event);
    batch.bytes += bytes;
    return sent;
  };
}

export function decodeBatch(body: unknown): QueueMessage[] {
  const events = parseJson(body);
  if (!Array.isArray(events)) throw new KiqCorruptJobError('a message with events is not a list');
  return events.map((event) => {
    const fields = readObject(event, 'event');
    return { queue: readString(fields, 'queue'), message: readString(fields, 'message') };
  });
}

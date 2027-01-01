import { ListSubscriptionsByTopicCommand, type SNSClient, UnsubscribeCommand } from '@aws-sdk/client-sns';
import { DeleteQueueCommand, ListQueueTagsCommand, type SQSClient } from '@aws-sdk/client-sqs';

const ALIVE_TAG = 'kiq-alive-at';
const DEAD_AFTER_MS = 300_000;

export const HEARTBEAT_MS = 60_000;

/** A process that listens renews this tag, so others can tell when it died. */
export function aliveTag(): Record<string, string> {
  return { [ALIVE_TAG]: String(Date.now()) };
}

/** Deletes the queues and the subscriptions of processes that died before they could do it. */
export async function removeDeadInboxes(args: {
  client: SNSClient;
  sqs: SQSClient;
  topicArn: string;
  queuePrefix: string;
  urlOf: (queueName: string) => string;
}): Promise<void> {
  const { client, sqs, topicArn, queuePrefix, urlOf } = args;

  async function isDead(QueueUrl: string): Promise<boolean> {
    try {
      const { Tags } = await sqs.send(new ListQueueTagsCommand({ QueueUrl }));
      return Number(Tags?.[ALIVE_TAG]) < Date.now() - DEAD_AFTER_MS;
    } catch (error) {
      if (isGone(error)) return true;
      throw error;
    }
  }

  const { Subscriptions = [] } = await client.send(
    new ListSubscriptionsByTopicCommand({ TopicArn: topicArn }),
  );
  await Promise.all(
    Subscriptions.map(async ({ Endpoint = '', SubscriptionArn }) => {
      const name = Endpoint.slice(Endpoint.lastIndexOf(':') + 1);
      if (!name.startsWith(queuePrefix) || !(await isDead(urlOf(name)))) return;
      await client.send(new UnsubscribeCommand({ SubscriptionArn }));
      await sqs.send(new DeleteQueueCommand({ QueueUrl: urlOf(name) })).catch((error) => {
        if (!isGone(error)) throw error;
      });
    }),
  );
}

function isGone(error: unknown): boolean {
  return error instanceof Error && error.name === 'QueueDoesNotExist';
}

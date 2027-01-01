import { DeleteCommand, type DynamoDBDocumentClient, paginateQuery } from '@aws-sdk/lib-dynamodb';
import { readNumber, readObject, readString } from '../../codec.js';
import { keepCountOf } from '../../retention.js';
import type { NewJob } from '../../types.js';
import { isExpired, jobKey, keptIn } from './item.js';
import { keptIndex } from './table.js';
import { unlessRejected } from './update.js';

const MAX_DELETES = 1_000;
const CHECKS_PER_COUNT = 10;

/** Deletes the oldest finished jobs of a queue over the count of the one that just finished. Never rejects. */
export type KeepNewest = (finished: {
  job: Pick<NewJob, 'queue' | 'id' | 'opts'>;
  state: 'completed' | 'failed';
}) => Promise<void>;

interface Kept {
  id: string;
  finishedAt: number;
}

/**
 * A look at the index reads as many entries as the queue keeps. So with a count over 10, only some jobs look,
 * which makes a look cost the same per job for every count.
 */
export function createKeepNewest(args: {
  dynamo: DynamoDBDocumentClient;
  table: string;
  onError(error: unknown): void;
}): KeepNewest {
  const { dynamo, table: TableName, onError } = args;

  async function findExtra({
    group,
    id,
    count,
  }: {
    group: string;
    id: string;
    count: number;
  }): Promise<Kept[]> {
    const query = {
      TableName,
      IndexName: keptIndex,
      ScanIndexForward: false,
      KeyConditionExpression: 'keptIn = :group',
      ExpressionAttributeValues: { ':group': group },
    };
    const others: Kept[] = [];
    for await (const { Items = [] } of paginateQuery({ client: dynamo }, query)) {
      others.push(...Items.filter((item) => item['sk'] !== id && !isExpired(item)).map(toKept));
    }
    return others.slice(count - 1, count - 1 + MAX_DELETES);
  }

  /** A job that runs again in the meantime no longer has this `finishedAt`. */
  async function remove({
    group,
    queue,
    id,
    finishedAt,
  }: Kept & { group: string; queue: string }): Promise<void> {
    const command = new DeleteCommand({
      TableName,
      Key: jobKey({ queue, id }),
      ConditionExpression: 'keptIn = :group AND finishedAt = :finishedAt',
      ExpressionAttributeValues: { ':group': group, ':finishedAt': finishedAt },
    });
    await unlessRejected(() => dynamo.send(command));
  }

  return async ({ job: { queue, id, opts }, state }) => {
    const count = keepCountOf({ opts, state });
    if (!count || Math.random() * count >= CHECKS_PER_COUNT) return;
    const group = keptIn({ queue, state });
    try {
      const extra = await findExtra({ group, id, count });
      await Promise.all(extra.map((kept) => remove({ ...kept, group, queue })));
    } catch (error) {
      onError(error);
    }
  };
}

function toKept(item: unknown): Kept {
  const fields = readObject(item, 'item');
  return { id: readString(fields, 'sk'), finishedAt: readNumber(fields, 'finishedAt') };
}

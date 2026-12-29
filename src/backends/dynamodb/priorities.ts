import { type DynamoDBDocumentClient, GetCommand, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { KiqCorruptJobError } from '../../errors.js';
import { pendingKey } from './keys.js';

export interface Priorities {
  remember(args: { queue: string; priority?: number | undefined }): Promise<void>;
  inUse(queue: string): Promise<number[]>;
}

export function createPriorities(args: { dynamo: DynamoDBDocumentClient; table: string }): Priorities {
  const { dynamo, table } = args;
  const remembered = new Set<string>();

  return {
    async remember({ queue, priority = 0 }) {
      const key = pendingKey({ queue, priority });
      if (priority === 0 || remembered.has(key)) return;
      await dynamo.send(
        new UpdateCommand({
          TableName: table,
          Key: { pk: prioritiesKey(queue) },
          UpdateExpression: 'ADD priorities :new',
          ExpressionAttributeValues: { ':new': new Set([priority]) },
        }),
      );
      remembered.add(key);
    },

    async inUse(queue) {
      const { Item } = await dynamo.send(
        new GetCommand({ TableName: table, Key: { pk: prioritiesKey(queue) } }),
      );
      const stored = Item ? decodePriorities(Item['priorities']) : [];
      return [0, ...stored].sort((a, b) => a - b);
    },
  };
}

function prioritiesKey(queue: string): string {
  return `priorities#${queue}`;
}

function decodePriorities(stored: unknown): number[] {
  if (!(stored instanceof Set)) throw new KiqCorruptJobError('priorities is not a set');
  return Array.from(stored, Number);
}

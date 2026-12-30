import { type DynamoDBDocumentClient, GetCommand, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { readObject } from '../../codec.js';
import type { Backend } from '../../types.js';

const Key = { pk: 'paused', sk: 'queues' };

/** Keeps the names of all paused queues in one row, so one small read tells them all. */
export function createPauseRow(args: {
  dynamo: DynamoDBDocumentClient;
  table: string;
}): Pick<Backend, 'setPaused' | 'pausedQueues'> {
  const { dynamo, table: TableName } = args;
  return {
    async setPaused({ queue, paused }) {
      const command = new UpdateCommand({
        TableName,
        Key,
        UpdateExpression: `${paused ? 'ADD' : 'DELETE'} queues :queues`,
        ExpressionAttributeValues: { ':queues': new Set([queue]) },
      });
      await dynamo.send(command);
    },

    async pausedQueues() {
      const { Item = {} } = await dynamo.send(new GetCommand({ TableName, Key, ConsistentRead: true }));
      const { queues } = readObject(Item, 'paused queues');
      return queues instanceof Set ? [...queues].map(String) : [];
    },
  };
}

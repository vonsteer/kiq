import { type DynamoDBDocumentClient, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { parseJson, readObject } from '../../codec.js';
import { UnrecoverableError } from '../../errors.js';
import type { ChildStore, JobRef } from '../../types.js';
import { finishedFields, jobKey, MAX_PAYLOAD_BYTES } from './item.js';
import type { KeepNewest } from './newest.js';
import { unlessRejected, updateInput } from './update.js';

/** Keeps the results of children in the row of their parent, which can hold 400 KB. */
export function createChildRows(args: {
  dynamo: DynamoDBDocumentClient;
  table: string;
  read(ref: JobRef): Promise<unknown>;
  keepNewest: KeepNewest;
}): ChildStore {
  const { dynamo, table, read, keepNewest } = args;

  return {
    async record({ parent, child, result }) {
      const stored = JSON.stringify(result);
      const bytes = Buffer.byteLength(stored);
      const command = new UpdateCommand({
        TableName: table,
        Key: jobKey(parent),
        ConditionExpression: 'contains(waitsFor, :child) AND roomBytes >= :bytes',
        UpdateExpression: 'SET childResults.#child = :result ADD roomBytes :used DELETE waitsFor :children',
        ExpressionAttributeNames: { '#child': child },
        ExpressionAttributeValues: {
          ...{ ':child': child, ':children': new Set([child]), ':result': stored },
          ...{ ':bytes': bytes, ':used': -bytes },
        },
      });
      if (await unlessRejected(() => dynamo.send(command))) return;
      const { waitsFor } = readObject((await read(parent)) ?? {}, 'item');
      if (!(waitsFor instanceof Set && waitsFor.has(child))) return;
      const limit = `the data and the child results of job ${parent.id} are over ${MAX_PAYLOAD_BYTES} bytes`;
      throw new UnrecoverableError(`${limit}, use a payloadStore with a low thresholdBytes`);
    },

    async failParent({ parent, child, error }) {
      const set = finishedFields({ job: parent, outcome: { state: 'failed', error } });
      const change = { key: jobKey(parent), expected: { state: 'delayed' }, set, remove: ['version'] };
      const input = updateInput({ table, change });
      const command = new UpdateCommand({
        ...input,
        ConditionExpression: `${input.ConditionExpression} AND contains(waitsFor, :child)`,
        ExpressionAttributeValues: { ...input.ExpressionAttributeValues, ':child': child },
      });
      if (!(await unlessRejected(() => dynamo.send(command)))) return false;
      await keepNewest({ job: parent, state: 'failed' });
      return true;
    },

    async results(ref) {
      const { childResults = {} } = readObject((await read(ref)) ?? {}, 'item');
      const stored = Object.entries(readObject(childResults, 'childResults'));
      return new Map(stored.map(([child, result]) => [child, parseJson(result)]));
    },
  };
}

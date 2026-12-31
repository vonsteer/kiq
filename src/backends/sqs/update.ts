import type { UpdateCommandInput } from '@aws-sdk/lib-dynamodb';
import { sleep } from '../../timers.js';

const CONFLICT_WAITS_MS = [10, 40, 100, 200];

export interface Key {
  pk: string;
  sk: string;
}

export interface Change {
  key: Key;
  /** What the row must hold now. `undefined` means the attribute must be missing. */
  expected: Record<string, string | number | undefined>;
  /** Rejects the change if the row is delayed until a later time. */
  dueBy?: number;
  set?: Record<string, unknown>;
  add?: Record<string, number>;
  remove?: readonly string[];
}

export function updateInput({ table, change }: { table: string; change: Change }): UpdateCommandInput {
  const { key, expected, dueBy, set = {}, add = {}, remove = [] } = change;
  const due = dueBy === undefined ? [] : ['state', 'runAt'];
  const names = [...Object.keys({ ...expected, ...set, ...add }), ...remove, ...due];
  const required = Object.entries(expected).filter(([, value]) => value !== undefined);
  return {
    TableName: table,
    Key: key,
    ConditionExpression: [
      ...Object.entries(expected).map(([name, value]) =>
        value === undefined ? `attribute_not_exists(#${name})` : `#${name} = :expected_${name}`,
      ),
      ...(dueBy === undefined ? [] : ['(#state <> :delayed OR #runAt <= :dueBy)']),
    ].join(' AND '),
    UpdateExpression: [
      clause({ keyword: 'SET', parts: Object.keys(set).map((name) => `#${name} = :${name}`) }),
      clause({ keyword: 'ADD', parts: Object.keys(add).map((name) => `#${name} :${name}`) }),
      clause({ keyword: 'REMOVE', parts: remove.map((name) => `#${name}`) }),
    ].join(' '),
    ExpressionAttributeNames: Object.fromEntries(names.map((name) => [`#${name}`, name])),
    ExpressionAttributeValues: {
      ...Object.fromEntries(Object.entries({ ...set, ...add }).map(([name, value]) => [`:${name}`, value])),
      ...Object.fromEntries(required.map(([name, value]) => [`:expected_${name}`, value])),
      ...(dueBy === undefined ? {} : { ':delayed': 'delayed', ':dueBy': dueBy }),
    },
  };
}

/** Sends a write, and returns nothing if its condition failed. Waits for a transaction on the same row. */
export async function unlessRejected<T>(
  send: () => Promise<T>,
  waits: number[] = CONFLICT_WAITS_MS,
): Promise<T | null> {
  try {
    return await send();
  } catch (error) {
    const name = error instanceof Error && error.name;
    if (name === 'ConditionalCheckFailedException') return null;
    const [ms, ...later] = waits;
    if (name !== 'TransactionConflictException' || ms === undefined) throw error;
    await sleep(ms);
    return unlessRejected(send, later);
  }
}

function clause({ keyword, parts }: { keyword: string; parts: string[] }): string {
  return parts.length > 0 ? `${keyword} ${parts.join(', ')}` : '';
}

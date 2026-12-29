import { randomUUID } from 'node:crypto';
import type { UpdateCommandInput } from '@aws-sdk/lib-dynamodb';

export interface Change {
  key: string;
  expected: { attribute: 'version' | 'token'; value: string };
  set: Record<string, unknown>;
  add?: Record<string, number>;
  remove?: readonly string[];
}

export function updateInput({ table, change }: { table: string; change: Change }): UpdateCommandInput {
  const { key, expected, add = {}, remove = [] } = change;
  const set = { ...change.set, version: randomUUID() };
  const names = [expected.attribute, ...Object.keys(set), ...Object.keys(add), ...remove];
  const values = Object.entries({ ...set, ...add }).map(([name, value]) => [`:${name}`, value]);
  return {
    TableName: table,
    Key: { pk: key },
    ConditionExpression: `#${expected.attribute} = :expected`,
    UpdateExpression: [
      clause({ keyword: 'SET', parts: Object.keys(set).map((name) => `#${name} = :${name}`) }),
      clause({ keyword: 'ADD', parts: Object.keys(add).map((name) => `#${name} :${name}`) }),
      clause({ keyword: 'REMOVE', parts: remove.map((name) => `#${name}`) }),
    ].join(' '),
    ExpressionAttributeNames: Object.fromEntries(names.map((name) => [`#${name}`, name])),
    ExpressionAttributeValues: { ...Object.fromEntries(values), ':expected': expected.value },
  };
}

export async function unlessRejected<T>(request: Promise<T>): Promise<T | null> {
  try {
    return await request;
  } catch (error) {
    if (error instanceof Error && error.name === 'ConditionalCheckFailedException') return null;
    throw error;
  }
}

function clause({ keyword, parts }: { keyword: string; parts: string[] }): string {
  return parts.length > 0 ? `${keyword} ${parts.join(', ')}` : '';
}

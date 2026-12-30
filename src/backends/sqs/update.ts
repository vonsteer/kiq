import type { UpdateCommandInput } from '@aws-sdk/lib-dynamodb';

export interface Key {
  pk: string;
  sk: string;
}

export interface Change {
  key: Key;
  /** What the row must hold now. `undefined` means the attribute must be missing. */
  expected: Record<string, string | undefined>;
  set?: Record<string, unknown>;
  add?: Record<string, number>;
  remove?: readonly string[];
}

export function updateInput({ table, change }: { table: string; change: Change }): UpdateCommandInput {
  const { key, expected, set = {}, add = {}, remove = [] } = change;
  const names = [...Object.keys({ ...expected, ...set, ...add }), ...remove];
  const required = Object.entries(expected).filter(([, value]) => value !== undefined);
  return {
    TableName: table,
    Key: key,
    ConditionExpression: Object.entries(expected)
      .map(([name, value]) =>
        value === undefined ? `attribute_not_exists(#${name})` : `#${name} = :expected_${name}`,
      )
      .join(' AND '),
    UpdateExpression: [
      clause({ keyword: 'SET', parts: Object.keys(set).map((name) => `#${name} = :${name}`) }),
      clause({ keyword: 'ADD', parts: Object.keys(add).map((name) => `#${name} :${name}`) }),
      clause({ keyword: 'REMOVE', parts: remove.map((name) => `#${name}`) }),
    ].join(' '),
    ExpressionAttributeNames: Object.fromEntries(names.map((name) => [`#${name}`, name])),
    ExpressionAttributeValues: {
      ...Object.fromEntries(Object.entries({ ...set, ...add }).map(([name, value]) => [`:${name}`, value])),
      ...Object.fromEntries(required.map(([name, value]) => [`:expected_${name}`, value])),
    },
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

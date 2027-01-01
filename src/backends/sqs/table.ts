import type { CreateTableCommandInput } from '@aws-sdk/client-dynamodb';

/** The attribute to enable TTL on. DynamoDB deletes finished jobs and old rate limit windows through it. */
export const ttlAttribute = 'expiresAt';

/** The index that `keepCounts` needs. Only holds finished jobs that set a count. */
export const keptIndex = 'kept';

const keepCountsDefinition = {
  AttributeDefinitions: [
    { AttributeName: 'keptIn', AttributeType: 'S' },
    { AttributeName: 'finishedAt', AttributeType: 'N' },
  ],
  GlobalSecondaryIndexes: [
    {
      IndexName: keptIndex,
      KeySchema: [
        { AttributeName: 'keptIn', KeyType: 'HASH' },
        { AttributeName: 'finishedAt', KeyType: 'RANGE' },
      ],
      Projection: { ProjectionType: 'INCLUDE', NonKeyAttributes: ['expiresAtMs'] },
    },
  ],
} satisfies Partial<CreateTableCommandInput>;

/** The table that `tracking` needs. With `keepCounts`, it also has the index for that. */
export function tableDefinition(
  table: string,
  { keepCounts = false }: { keepCounts?: boolean } = {},
): CreateTableCommandInput {
  const { AttributeDefinitions = [], ...indexes } = keepCounts ? keepCountsDefinition : {};
  return {
    TableName: table,
    BillingMode: 'PAY_PER_REQUEST',
    KeySchema: [
      { AttributeName: 'pk', KeyType: 'HASH' },
      { AttributeName: 'sk', KeyType: 'RANGE' },
    ],
    AttributeDefinitions: [
      { AttributeName: 'pk', AttributeType: 'S' },
      { AttributeName: 'sk', AttributeType: 'S' },
      ...AttributeDefinitions,
    ],
    ...indexes,
  };
}

import type { CreateTableCommandInput } from '@aws-sdk/client-dynamodb';

/** The attribute to enable TTL on. DynamoDB deletes finished jobs and old rate limit windows through it. */
export const ttlAttribute = 'expiresAt';

/** The table that `tracking` needs. */
export function tableDefinition(table: string): CreateTableCommandInput {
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
    ],
  };
}

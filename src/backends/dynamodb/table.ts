import type { CreateTableCommandInput, GlobalSecondaryIndex } from '@aws-sdk/client-dynamodb';

/** The attribute to enable TTL on. DynamoDB deletes finished jobs and old rate limit windows through it. */
export const ttlAttribute = 'expiresAt';

/** The table that `dynamoBackend` and `sqsBackend` need. */
export function tableDefinition(table: string): CreateTableCommandInput {
  return {
    TableName: table,
    BillingMode: 'PAY_PER_REQUEST',
    KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
    AttributeDefinitions: [
      { AttributeName: 'pk', AttributeType: 'S' },
      { AttributeName: 'gsi1pk', AttributeType: 'S' },
      { AttributeName: 'gsi1sk', AttributeType: 'S' },
      { AttributeName: 'gsi2pk', AttributeType: 'S' },
      { AttributeName: 'leaseUntil', AttributeType: 'N' },
      { AttributeName: 'gsi3pk', AttributeType: 'S' },
      { AttributeName: 'gsi3sk', AttributeType: 'S' },
    ],
    GlobalSecondaryIndexes: [
      index({ name: 'GSI1', partition: 'gsi1pk', sort: 'gsi1sk', include: ['id', 'version'] }),
      index({ name: 'GSI2', partition: 'gsi2pk', sort: 'leaseUntil', include: ['id', 'version'] }),
      index({ name: 'GSI3', partition: 'gsi3pk', sort: 'gsi3sk', include: ['id', 'expiresAtMs'] }),
    ],
  };
}

function index(args: {
  name: string;
  partition: string;
  sort: string;
  include: string[];
}): GlobalSecondaryIndex {
  return {
    IndexName: args.name,
    KeySchema: [
      { AttributeName: args.partition, KeyType: 'HASH' },
      { AttributeName: args.sort, KeyType: 'RANGE' },
    ],
    Projection: { ProjectionType: 'INCLUDE', NonKeyAttributes: args.include },
  };
}

import type { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { createRows } from './rows.js';
import type { SqsTracking } from './tracking.js';

export { tableDefinition, ttlAttribute } from './table.js';
export type { SqsTracking } from './tracking.js';

export interface DynamoTrackingOptions {
  client: DynamoDBClient;
  table: string;
  /** The queues to leave out. */
  except?: readonly string[];
  /**
   * Allows `keepCompletedCount` and `keepFailedCount`. Needs an index and the permission to query it. Each
   * finished job with a count costs three more writes.
   */
  keepCounts?: boolean;
}

/** Keeps a row per job in DynamoDB, for everything SQS can't tell. */
export function dynamoTracking(options: DynamoTrackingOptions): SqsTracking {
  const { client, table, except = [], keepCounts = false } = options;
  return { except, keepCounts, openRows: (onError) => createRows({ client, table, onError }) };
}

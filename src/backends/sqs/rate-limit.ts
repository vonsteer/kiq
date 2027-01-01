import { type DynamoDBDocumentClient, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { ttlAttribute } from './table.js';
import { unlessRejected } from './update.js';

export async function takeRateLimit(args: {
  dynamo: DynamoDBDocumentClient;
  table: string;
  key: string;
  max: number;
  windowMs: number;
}): Promise<number> {
  const { dynamo, table, key, max, windowMs } = args;
  const now = Date.now();
  const startsAt = now - (now % windowMs);
  const endsAt = startsAt + windowMs;
  const command = new UpdateCommand({
    TableName: table,
    Key: { pk: `rate#${key}`, sk: String(startsAt) },
    ConditionExpression: 'attribute_not_exists(#used) OR #used < :max',
    UpdateExpression: 'SET #ttl = :ttl ADD #used :one',
    ExpressionAttributeNames: { '#used': 'used', '#ttl': ttlAttribute },
    ExpressionAttributeValues: { ':max': max, ':one': 1, ':ttl': Math.ceil(endsAt / 1_000) },
  });
  const taken = max > 0 && (await unlessRejected(() => dynamo.send(command)));
  return taken ? 0 : endsAt - now;
}

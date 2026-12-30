# Backends

|                              | Postgres                 | Redis      | DynamoDB                                | SQS + DynamoDB   |
| ---------------------------- | ------------------------ | ---------- | --------------------------------------- | ---------------- |
| Priority                     | Yes                      | Yes        | Yes                                     | No, throws       |
| Longest delay                | No limit                 | No limit   | No limit                                | 14 days          |
| Biggest payload              | 64 MB                    | 64 MB      | 350,000 bytes, data and result together | Same as DynamoDB |
| Finished jobs are deleted by | Workers, when they claim | Key expiry | DynamoDB TTL                            | DynamoDB TTL     |

Every backend passes the same test suite, `test/conformance.ts`.

## Postgres

Run the SQL once, with your migration tool:

```ts
import { migrations } from '@vonsteer/kiq/postgres';

for (const sql of migrations()) await pool.query(sql);
```

It creates the schema `kiq`. Pass another name to both `migrations('jobs')` and `postgresBackend({ pool, schema: 'jobs' })`. Tested on Postgres 15, 18 and 19.

## Redis

```ts
redisBackend({ client: new Redis(url), prefix: 'kiq' });
```

All keys of a queue share one hash tag, so a queue stays on one cluster slot. Set `maxmemory-policy noeviction`, or Redis can drop jobs. Without persistence (AOF), a Redis restart loses jobs.

## DynamoDB

```ts
import { CreateTableCommand, UpdateTimeToLiveCommand } from '@aws-sdk/client-dynamodb';
import { tableDefinition, ttlAttribute } from '@vonsteer/kiq/dynamodb';

await client.send(new CreateTableCommand(tableDefinition('jobs')));
await client.send(
  new UpdateTimeToLiveCommand({
    TableName: 'jobs',
    TimeToLiveSpecification: { Enabled: true, AttributeName: ttlAttribute },
  }),
);
```

In production, create the same table with Terraform or CDK: `tableDefinition` returns the keys and the three indexes. Without TTL, finished jobs are hidden but never deleted.

- Each job state of a queue is one index partition. DynamoDB allows about 1,000 writes a second per partition, so split busier traffic over several queues.
- A claim costs one query for every priority the queue has ever used. Use a handful of priorities, not thousands.

## SQS + DynamoDB

```ts
sqsBackend({
  sqs,
  dynamo,
  table: 'jobs',
  queueUrl: (queue) => `https://sqs.us-east-1.amazonaws.com/111122223333/${queue}`,
});
```

SQS says when a job is due, and the table (the same one as above) holds the job.

- Give every kiq queue its own standard queue. FIFO queues don't work.
- Set the message retention to 14 days.
- Don't set a low `maxReceiveCount` on a dead-letter queue. A delayed job is received several times before it runs.

## S3 payloads

```ts
createKiq({ backend, payloadStore: s3Payloads({ client: s3, bucket: 'my-bucket', prefix: 'kiq/' }) });
```

A payload over `thresholdBytes` (200,000 if left out), or one that doesn't fit in the backend, goes to S3. Producers and workers both need the store. kiq never deletes the objects, so add a lifecycle rule that keeps them longer than your longest delay plus the time you keep finished jobs:

```json
{
  "Rules": [
    { "ID": "kiq", "Status": "Enabled", "Filter": { "Prefix": "kiq/" }, "Expiration": { "Days": 30 } }
  ]
}
```

## IAM permissions

Grant only these actions, on only these resources:

| Backend        | Actions                                                                                       | Resources                             |
| -------------- | --------------------------------------------------------------------------------------------- | ------------------------------------- |
| DynamoDB       | `dynamodb:GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`                            | The table and `table/<name>/index/*`  |
| SQS + DynamoDB | The same, and `sqs:SendMessage`, `ReceiveMessage`, `DeleteMessage`, `ChangeMessageVisibility` | The table, its indexes and each queue |
| S3 payloads    | `s3:PutObject`, `s3:GetObject`                                                                | `arn:aws:s3:::<bucket>/<prefix>*`     |

Workers need `sqs:SendMessage` too, because they send a new message for a job whose message got lost. Customer-managed KMS keys need their own permissions.

# Backends

|                               | Postgres                 | Redis      | DynamoDB                                |
| ----------------------------- | ------------------------ | ---------- | --------------------------------------- |
| New jobs reach an idle worker | At once                  | At once    | Within 5 s, or at once with SQS         |
| Biggest payload               | 64 MB                    | 64 MB      | 350,000 bytes, data and result together |
| Finished jobs are deleted by  | Workers, when they claim | Key expiry | DynamoDB TTL                            |

All of them have priorities, and delays of any length. Every backend passes the same test suite, `test/conformance.ts`.

Use the database you already run. If you are on AWS and don't want to run a server, use DynamoDB, and add SQS if new jobs must start within a second.

A wake-up can get lost, so workers also poll: after 1 s without jobs, and then up to every 5 s. You can change this with `idleWait` in `createKiq`. Delayed jobs and retries start on time on every backend, because a worker knows when the next one is due.

## Postgres

Run the SQL once, with your migration tool:

```ts
import { migrations } from '@vonsteer/kiq/postgres';

for (const sql of migrations()) await pool.query(sql);
```

It creates the schema `kiq`. Pass another name to both `migrations('jobs')` and `postgresBackend({ pool, schema: 'jobs' })`. Tested on Postgres 15, 18 and 19.

While a worker runs, the backend holds one connection of the pool to `LISTEN`. Set `wakeUp: false` to turn this off, for example behind PgBouncer in transaction mode, where `LISTEN` doesn't work. A pool with `max: 1` never listens, so its workers only hear about jobs from their own process.

## Redis

```ts
redisBackend({ client: new Redis(url), prefix: 'kiq' });
```

All keys of a queue share one hash tag, so a queue stays on one cluster slot. Set `maxmemory-policy noeviction`, or Redis can drop jobs. Without persistence (AOF), a Redis restart loses jobs.

While a worker runs, the backend opens a second connection to subscribe. Set `wakeUp: false` to turn this off. If you limit a Redis user with ACLs, give it access to the channels `<prefix>:*`.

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
- A claim costs one query for every priority the queue has ever used. Keep to a handful of priorities.

### Wake workers with SQS

```ts
import { sqsWakeUp } from '@vonsteer/kiq/sqs';

dynamoBackend({
  client,
  table: 'jobs',
  wakeUp: sqsWakeUp({
    client: sqs,
    queueUrl: (queue) => `https://sqs.us-east-1.amazonaws.com/111122223333/${queue}`,
  }),
});
```

kiq sends an SQS message for each new job. The message only tells a worker to look in the table, where the job is. Producers and workers both need `wakeUp`.

- Give every kiq queue its own standard queue. FIFO queues don't work.
- Set the message retention to 1 minute, the shortest that SQS allows. Busy workers don't read the messages, so old ones pile up and later wake workers for nothing.
- You don't need a dead-letter queue.
- If a message can't be sent, the job is still added, and starts at the next poll. The error goes to `onError`, or to `console.error` if you leave it out.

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

| For            | Actions                                                            | Resources                            |
| -------------- | ------------------------------------------------------------------ | ------------------------------------ |
| DynamoDB       | `dynamodb:GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query` | The table and `table/<name>/index/*` |
| SQS, producers | `sqs:SendMessage`                                                  | Each queue                           |
| SQS, workers   | `sqs:SendMessage`, `ReceiveMessage`, `DeleteMessage`               | Each queue                           |
| S3 payloads    | `s3:PutObject`, `s3:GetObject`                                     | `arn:aws:s3:::<bucket>/<prefix>*`    |

Workers send messages too, when they retry a job or give one back. Customer-managed KMS keys need their own permissions.

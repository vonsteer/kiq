# Backends

|                                   | Postgres                 | Redis or Valkey       | SQS with DynamoDB                       | SQS alone        |
| --------------------------------- | ------------------------ | --------------------- | --------------------------------------- | ---------------- |
| Biggest payload                   | 64 MB                    | 64 MB                 | 350,000 bytes, data and result together | 350,000 bytes    |
| Priorities                        | Yes                      | Yes                   | By level                                | By level         |
| Read, list, count and cancel jobs | Yes                      | Yes                   | Yes                                     | No               |
| Wait for a result                 | Yes                      | Yes                   | Yes                                     | No               |
| Rate limits                       | Yes                      | Yes                   | Yes                                     | No               |
| Run a job now                     | Yes                      | Yes                   | Yes                                     | No               |
| Pause a queue                     | Yes                      | Yes                   | Yes                                     | No               |
| Keep the newest finished jobs     | Yes                      | Yes                   | No                                      | No               |
| `deduplication`                   | Yes                      | Yes                   | Yes                                     | No               |
| [Events](events.md)               | Yes                      | Yes                   | No                                      | No               |
| [Flows](flows.md)                 | Yes                      | Yes                   | Yes                                     | No               |
| `jobId` is unique                 | While the job is kept    | While the job is kept | While the job is kept                   | For 5 minutes    |
| Finished jobs are deleted by      | Workers, when they claim | Key expiry            | DynamoDB TTL                            | Workers, at once |

All of them have retries, schedules and delays of any length, and start a new job at once if a worker is idle. The same test suite, `test/conformance.ts`, runs on all of them. SQS runs it with DynamoDB.

Use the database you already run. If you are on AWS and don't want to run a server, use SQS. [Why kiq](why.md) compares what they cost and how fast they are.

A wake-up can get lost, so workers also look for jobs after 1 s without any, and then up to every 5 s. You can change this with `idleWait` in `createKiq`. Delayed jobs and retries start on time on every backend.

## Postgres

Run the SQL once, with your migration tool:

```ts
import { migrations } from '@vonsteer/kiq/postgres';

for (const sql of migrations()) await pool.query(sql);
```

It creates the schema `kiq`. Pass another name to both `migrations('jobs')` and `postgresBackend({ pool, schema: 'jobs' })`. Tested on Postgres 15, 18 and 19.

Each statement runs once. A new version of kiq only adds statements at the end of the list, so after an upgrade run the ones you don't have yet. Version 0.3 adds the second and the third, and version 0.4.2 adds the fourth, the fifth and the sixth. Run them before you start the new version, because it uses them for every job.

The fourth creates an index on `kiq.jobs`, for [`keepCompletedCount` and `keepFailedCount`](tasks.md#keep-the-newest-jobs). Postgres blocks writes to the table while it builds the index. If you keep many jobs, first create the same index yourself with `CREATE INDEX CONCURRENTLY`. The migration then does nothing.

The fifth creates the table `kiq.deduplications`, for [`deduplication`](tasks.md#send-a-job-only-once).

The sixth adds two columns to `kiq.jobs` and the table `kiq.children`, for [flows](flows.md).

While a worker runs, the backend holds one connection of the pool to `LISTEN`. Set `wakeUp: false` to turn this off, for example behind PgBouncer in transaction mode, where `LISTEN` doesn't work. A pool with `max: 1` never listens, so its workers only hear about jobs from their own process. [`kiq.events()`](events.md) listens on the same connection, also with `wakeUp: false`, and throws on a pool with `max: 1`.

### Transactions

`backend.inTransaction(client, fn)` sends the queries of `fn` through your own client, the one that ran `BEGIN`:

```ts
await backend.inTransaction(client, async () => {
  await billOrder.kiq({ id });
  await reminder.cancel();
});
```

- Tasks, `kiq.add`, `kiq.flow`, `handle.cancel()`, `handle.runNow()`, `handle.state()` and `kiq.get` use the transaction, also through the Bull and BullMQ layers. Everything else uses the pool.
- Workers see and hear about the job when you commit.
- `client` is a `pg` client. From an ORM, pass the `pg` client it holds.
- Await every send in `fn`. One that finishes later goes through the pool.
- If a query fails, Postgres aborts the transaction, so roll back.

## Redis and Valkey

```ts
redisBackend({ client: new Redis(url), prefix: 'kiq' });
```

For [Valkey](https://valkey.io), use its own client, `iovalkey`:

```ts
import { valkeyBackend } from '@vonsteer/kiq/valkey';
import { Redis } from 'iovalkey';

valkeyBackend({ client: new Redis(url), prefix: 'kiq' });
```

Both backends are the same code and store the same keys, so you can point `ioredis` at Valkey, or move from one to the other. `@valkey/valkey-glide` has another API and doesn't work.

All keys of a queue share one hash tag, so a queue stays on one cluster slot. Set `maxmemory-policy noeviction`, or Redis can drop jobs. Without persistence (AOF), a Redis restart loses jobs.

While a worker runs, the backend opens a second connection to subscribe. Set `wakeUp: false` to turn this off. [`kiq.events()`](events.md) subscribes on the same connection, also with `wakeUp: false`. If you limit a Redis user with ACLs, give it access to the channels `<prefix>:*`.

## SQS

```sh
npm install @vonsteer/kiq @aws-sdk/client-sqs @aws-sdk/lib-dynamodb
```

```ts
import { sqsBackend } from '@vonsteer/kiq/sqs';

const url = 'https://sqs.us-east-1.amazonaws.com/111122223333';

sqsBackend({
  client: sqs,
  jobsUrl: (queue) => `${url}/${queue}.fifo`,
  delaysUrl: `${url}/kiq-delays`,
  tracking: { client: dynamo, table: 'jobs', except: ['webhooks'] },
});
```

SQS carries the jobs. `tracking` also keeps a row per job in DynamoDB, and `except` lists the queues that don't need one.

### Choose what to track

A queue without tracking costs less, because it makes no DynamoDB requests for a job that succeeds. The whole job travels in the message. `kiq.get`, `kiq.counts`, `handle.cancel()`, `handle.result()`, `deduplication`, a rate limit and a job [with children](flows.md) throw `KiqUnsupportedError`, and so does `kiq.jobs` for every state except `failed`. If you set `tracking`, failed jobs of the queues in `except` are still written to the table, so you can list them and run them again with `handle.runNow()`.

Track the queues where you need any of these, or where a `jobId` must stay unique for longer than 5 minutes. Without tracking, `unschedule` stops a schedule, but the next slot is already queued and still runs once.

Without tracking, progress and changed data are kept in the memory of the worker and go into the message of the next attempt. They are lost if the worker dies.

SQS doesn't deliver a message twice while a worker holds it. In both modes a job whose worker dies or loses its lease is reported as stalled, and [runs again if it has attempts left](retries.md#when-a-worker-dies). Set `maxStalledCount: 0` on the worker to always fail such a job. In rare cases that also fails a job that never started: SQS can hand it over just as the process is killed.

### Priorities

List the queues that need priorities, with the highest priority number of each level. Jobs above the last number go to one more level. Each level is a FIFO queue of its own, and level 0 is the most urgent:

```ts
sqsBackend({
  client: sqs,
  jobsUrl: (queue, level) => `${url}/${queue}${level ? `-${level}` : ''}.fifo`,
  delaysUrl: `${url}/kiq-delays`,
  priorities: { emails: [1, 10] },
});
```

| Priority     | SQS queue       |
| ------------ | --------------- |
| None, 0 or 1 | `emails.fifo`   |
| 2 to 10      | `emails-1.fifo` |
| 11 and above | `emails-2.fifo` |

- Workers take a job from a level only when the levels before it look empty. If the urgent levels never empty, the other jobs keep waiting.
- Jobs in the same level run in about the order you add them, even if their priorities differ.
- A priority on a queue that isn't listed throws `KiqUnsupportedError`.
- In the Bull layer, jobs without a priority run last, as in Bull, so they go to the last level.
- Without tracking, a `jobId` is only unique within its level.
- Use the same `jobsUrl` and `priorities` in every process that shares a delays queue. Any worker can move a delayed job, and one without `priorities` puts it in level 0.
- Each level costs one more open receive per process, see [costs](#costs-and-limits). Two or three levels are enough for most queues.
- Before you remove a level or change its URL, let its SQS queue run empty.

### Create the queues and the table

kiq never creates queues or tables, and doesn't need the permission to. Create them with Terraform, CDK or the AWS console, and pass their URLs to `sqsBackend`. They can have any name.

|                       | Jobs queues                       | Delays queue  |
| --------------------- | --------------------------------- | ------------- |
| Type                  | FIFO, so the name ends in `.fifo` | Standard      |
| Maximum message size  | 1 MiB                             | 1 MiB         |
| Message retention     | 14 days                           | 14 days       |
| Deduplication scope   | Message group                     | Doesn't apply |
| FIFO throughput limit | Per queue                         | Doesn't apply |
| Dead-letter queue     | None                              | None          |
| Visibility timeout    | Any, kiq sets it on each receive  | Any           |
| Receive wait time     | Any, kiq sets it on each receive  | Any           |

Set the size and the retention yourself. Terraform defaults to 256 KiB and 4 days, so big payloads would be refused and jobs could be lost early.

The table is only for `tracking`. It has a string partition key `pk`, a string sort key `sk`, TTL on `expiresAt`, and no indexes.

#### With Terraform

```hcl
resource "aws_sqs_queue" "jobs" {
  for_each = toset(["emails", "webhooks"])

  name                      = "${each.key}.fifo"
  fifo_queue                = true
  deduplication_scope       = "messageGroup"
  fifo_throughput_limit     = "perQueue"
  max_message_size          = 1048576
  message_retention_seconds = 1209600
}

resource "aws_sqs_queue" "delays" {
  name                      = "kiq-delays"
  max_message_size          = 1048576
  message_retention_seconds = 1209600
}

resource "aws_dynamodb_table" "jobs" {
  name         = "jobs"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  range_key    = "sk"

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "sk"
    type = "S"
  }

  ttl {
    attribute_name = "expiresAt"
    enabled        = true
  }
}

data "aws_iam_policy_document" "worker" {
  statement {
    actions = [
      "sqs:SendMessage",
      "sqs:ReceiveMessage",
      "sqs:DeleteMessage",
      "sqs:ChangeMessageVisibility",
    ]
    resources = concat([aws_sqs_queue.delays.arn], [for queue in aws_sqs_queue.jobs : queue.arn])
  }

  statement {
    actions = [
      "dynamodb:GetItem",
      "dynamodb:PutItem",
      "dynamodb:UpdateItem",
      "dynamodb:DeleteItem",
      "dynamodb:Query",
    ]
    resources = [aws_dynamodb_table.jobs.arn]
  }
}

output "container_environment" {
  value = {
    JOBS_URLS  = jsonencode({ for name, queue in aws_sqs_queue.jobs : name => queue.url })
    DELAYS_URL = aws_sqs_queue.delays.url
    JOBS_TABLE = aws_dynamodb_table.jobs.name
  }
}
```

Give the output to your container as environment variables, and read them in the app:

```ts
const { JOBS_URLS = '{}', DELAYS_URL = '', JOBS_TABLE = '' } = process.env;
const urls = new Map<string, string>(Object.entries(JSON.parse(JOBS_URLS)));

function jobsUrl(queue: string): string {
  const url = urls.get(queue);
  if (!url) throw new Error(`no SQS queue for ${queue}`);
  return url;
}

sqsBackend({ client: sqs, jobsUrl, delaysUrl: DELAYS_URL, tracking: { client: dynamo, table: JOBS_TABLE } });
```

A queue with [priorities](#priorities) needs one entry per level, such as `emails` and `emails-1`.

#### In tests and local development

An emulator starts empty, so create the queues and the table from code there:

```ts
import { CreateTableCommand, UpdateTimeToLiveCommand } from '@aws-sdk/client-dynamodb';
import { CreateQueueCommand } from '@aws-sdk/client-sqs';
import { jobsQueueAttributes, tableDefinition, ttlAttribute } from '@vonsteer/kiq/sqs';

await sqs.send(new CreateQueueCommand({ QueueName: 'emails.fifo', Attributes: jobsQueueAttributes }));
await sqs.send(new CreateQueueCommand({ QueueName: 'kiq-delays' }));

await dynamo.send(new CreateTableCommand(tableDefinition('jobs')));
await dynamo.send(
  new UpdateTimeToLiveCommand({
    TableName: 'jobs',
    TimeToLiveSpecification: { Enabled: true, AttributeName: ttlAttribute },
  }),
);
```

#### Good to know

- The queues from `jobsUrl` are FIFO queues. Each job is a message group of its own, so jobs run in parallel and one slow job doesn't hold up the others.
- `delaysUrl` is one standard queue for the delayed jobs and retries of every kiq queue, because FIFO queues can't delay a single message. Any worker moves a job from there to its own queue when it is due.
- Don't add a dead-letter queue. kiq fails a job after its last attempt, and a redrive policy would take the message away before that.
- SQS keeps a message for 14 days at most, so a job that no worker takes for that long is lost. Long delays are safe while a worker is running, because the message is sent again every 15 minutes.
- Without TTL, finished jobs are hidden but never deleted from the table.

Several quiet kiq queues can share one FIFO queue: return the same URL for them. All processes that read it must have workers for all of its kiq queues. Give a busy queue its own, because a backlog holds up everything that shares it.

### Costs and limits

- One process keeps one receive open per quiet SQS queue, which is about 260,000 requests a month per queue and process. On a busy queue it opens up to 5, if the worker has room for the jobs.
- `worker.close()` waits for the open receives, up to 10 seconds, while running jobs finish. Without the wait, SQS would hand the next jobs to the closed worker and hide them until the lease ends.
- Keep the FIFO throughput limit on `perQueue`. SQS then takes 300 requests of each kind a second, with up to 10 jobs in a request. That was about 3,000 jobs a second in our tests, for all workers of the queue together. With `perMessageGroupId` it takes more, but after a burst of 10,000 jobs we saw SQS deliver the next jobs seconds late, some after more than a minute. If your queues use it, change the setting. The queue keeps its jobs.
- A queue with `tracking` runs about 500 jobs a second at most, and more workers don't help. Its rows share one DynamoDB partition key, which takes 1,000 writes a second, and each job needs two after it is added. Split a busier queue in several, or don't track it.
- A job with `deduplication` writes a second small row in the same DynamoDB transaction, so adding it costs about four times the write units, and finishing it one more write.
- The data of a job and the results of its [children](flows.md#limits) must fit in 350,000 bytes together, because they share a row. A result adds one write to the row of the parent, which costs one write unit for each KB of the whole row.
- When SQS throttles, kiq sends messages again for about 6 seconds before the call fails.
- The AWS SDK opens 50 connections per client by default. Raise `maxSockets` if a process works on more than about 40 quiet queues or 8 busy ones.
- `kiq.counts` and `kiq.jobs` read every row that the queue keeps, payloads included. On a queue that you count often, set `keepCompletedMs: 0` or a short time.
- With `tracking`, each process that runs workers reads one row every 5 seconds to see which queues are paused. That is about 520,000 small reads a month.
- Jobs that are sent at the same time share a request. `addBulk` of the Bull and BullMQ layers does this, and `Promise.all` over `kiq.add` does too. If one of them can't be sent, the others still are.
- SQS leases last whole seconds, 12 hours at most from the time a worker receives the job.
- A job over a rate limit is sent again, which costs requests. Use rate limits on slow queues.
- Rate limit windows follow the clock, so the first one can be shorter.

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

| For            | Actions                                                                         | Resources                         |
| -------------- | ------------------------------------------------------------------------------- | --------------------------------- |
| SQS, producers | `sqs:SendMessage`                                                               | Each queue and the delays queue   |
| SQS, workers   | `sqs:SendMessage`, `ReceiveMessage`, `DeleteMessage`, `ChangeMessageVisibility` | Each queue and the delays queue   |
| DynamoDB       | `dynamodb:GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`              | The table                         |
| S3 payloads    | `s3:PutObject`, `s3:GetObject`                                                  | `arn:aws:s3:::<bucket>/<prefix>*` |

Workers send messages too, when they retry a job or give one back. Customer-managed KMS keys need their own permissions.

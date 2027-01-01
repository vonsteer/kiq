# Backends

|                                   | Postgres                 | Redis or Valkey       | SQS with DynamoDB                                 | SQS alone                                         |
| --------------------------------- | ------------------------ | --------------------- | ------------------------------------------------- | ------------------------------------------------- |
| Biggest payload                   | 64 MB                    | 64 MB                 | 350,000 bytes, data and result together           | 350,000 bytes                                     |
| Priorities                        | Yes                      | Yes                   | By level                                          | By level                                          |
| Read, list, count and cancel jobs | Yes                      | Yes                   | Yes                                               | No                                                |
| Wait for a result                 | Yes                      | Yes                   | Yes                                               | No                                                |
| Rate limits                       | Yes                      | Yes                   | Yes                                               | No                                                |
| Run a job now                     | Yes                      | Yes                   | Yes                                               | No                                                |
| Pause a queue                     | Yes                      | Yes                   | Yes                                               | No                                                |
| Keep the newest finished jobs     | Yes                      | Yes                   | [Opt-in](#keep-the-newest-jobs), costs extra      | No                                                |
| `deduplication`                   | Yes                      | Yes                   | Yes                                               | No                                                |
| [Events](events.md)               | Yes                      | Yes                   | [Opt-in](#events-from-every-process), costs extra | [Opt-in](#events-from-every-process), costs extra |
| [Flows](flows.md)                 | Yes                      | Yes                   | Yes                                               | No                                                |
| `jobId` is unique                 | While the job is kept    | While the job is kept | While the job is kept                             | For 5 minutes                                     |
| Finished jobs are deleted by      | Workers, when they claim | Key expiry            | DynamoDB TTL                                      | Workers, at once                                  |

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
npm install @vonsteer/kiq @aws-sdk/client-sqs
npm install @aws-sdk/client-dynamodb @aws-sdk/lib-dynamodb # only for tracking
```

```ts
import { dynamoTracking } from '@vonsteer/kiq/dynamodb';
import { sqsBackend } from '@vonsteer/kiq/sqs';

const url = 'https://sqs.us-east-1.amazonaws.com/111122223333';

sqsBackend({
  client: sqs,
  jobsUrl: (queue) => `${url}/${queue}.fifo`,
  delaysUrl: `${url}/kiq-delays`,
  tracking: dynamoTracking({ client: dynamo, table: 'jobs', except: ['webhooks'] }),
});
```

SQS carries the jobs. `tracking` also keeps a row per job in DynamoDB, and `except` lists the queues that don't need one.

### Choose what to track

A queue without tracking costs less, because it makes no DynamoDB requests for a job that succeeds. The whole job travels in the message. `kiq.get`, `kiq.counts`, `handle.cancel()`, `handle.result()`, `deduplication`, a rate limit and a job [with children](flows.md) throw `KiqUnsupportedError`, and so does `kiq.jobs` for every state except `failed`. If you set `tracking`, failed jobs of the queues in `except` are still written to the table, so you can list them and run them again with `handle.runNow()`.

Track the queues where you need any of these, or where a `jobId` must stay unique for longer than 5 minutes. Without tracking, `unschedule` stops a schedule, but the next slot is already queued and still runs once.

Without tracking, progress and changed data are kept in the memory of the worker and go into the message of the next attempt. They are lost if the worker dies.

### How retries work

When an attempt fails, kiq keeps the message in its queue and hides it until the next attempt. SQS counts how often it hands a message over, and that count is the number of attempts. A retry sends nothing and deletes nothing.

SQS doesn't deliver a message twice while a worker holds it. If the worker dies or loses its lease, the message comes back, and [the job runs again if it has attempts left](retries.md#when-a-worker-dies). What kiq knows about it depends on the mode:

|                                                          | With tracking                         | Without tracking                                            |
| -------------------------------------------------------- | ------------------------------------- | ----------------------------------------------------------- |
| A worker dies                                            | Counts as a stall                     | Uses an attempt, because it looks like a retry              |
| `stalled` event                                          | Each time                             | Only after the last attempt                                 |
| `maxStalledCount`                                        | Counts apart from the attempts        | Only counts stalls after the last attempt                   |
| Error of the attempt before                              | Known                                 | Not known                                                   |
| A new job with the `jobId` of one that waits for a retry | Refused, until you cancel the old one | Dropped for 5 minutes, then waits until the old one is done |

Set `maxStalledCount: 0` on the worker to always fail a tracked job whose worker died. In rare cases that also fails a job that never started: SQS can hand it over just as the process is killed.

kiq still sends a new message and deletes the old one in these cases:

- The next attempt is more than 12 hours away. SQS can't hide a message for longer.
- The next attempt starts more than 7 days after the message was sent. SQS deletes messages after 14 days, also hidden ones.
- The queue isn't tracked, and the attempt changed the data or the progress of the job.
- A worker gives back a job that doesn't count as an attempt: on shutdown, over a rate limit, or because it has no room for it.

Jobs that wait for a retry count as in flight, so SQS shows them under `ApproximateNumberOfMessagesNotVisible`. A FIFO queue can have 120,000 messages in flight. Above that, workers get no jobs from it until some are done or due.

**Update all workers of an untracked queue at the same time** when you come from a version that sent a new message for each retry. A worker of that version takes each retry for a stall. With `maxStalledCount` set, as the Bull and BullMQ layers do, it can fail a job that has attempts left.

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

### Keep failed jobs in a dead-letter queue

Without `tracking`, nothing is left of a job that failed for good. Set `deadLettersUrl` to keep these jobs in a dead-letter queue:

```ts
sqsBackend({
  client: sqs,
  jobsUrl: (queue) => `${url}/${queue}.fifo`,
  delaysUrl: `${url}/kiq-delays`,
  deadLettersUrl: (queue) => `${url}/${queue}-dead.fifo`,
});
```

- kiq sends a job there after its last attempt, an `UnrecoverableError`, a failure after `ctx.discard()`, or too many stalls. Only then does it delete the job from its own queue. If the send fails, the job stays in its queue and comes back when its lease ends.
- The message has the `queue` and the `id` of the job, the first 10,000 characters of the `error`, the time it failed in `finishedAt`, and the name and data under `job`. Limit who can read the queue.
- With `tracking`, failed jobs are also kept in the table, as before.
- A job that fails because of its [child](flows.md#when-a-child-fails) isn't sent. Redrive the child, and the jobs above it run after it.
- Data in a [payload store](#s3-payloads) stays there, and the message only points to it. Keep those objects at least 14 days longer.
- SQS deletes the messages after 14 days, so set [an alarm](#with-terraform).

#### Run the jobs again

Fix the cause, then start a redrive. In the AWS console, choose a custom destination.

```sh
aws sqs start-message-move-task \
  --source-arn arn:aws:sqs:us-east-1:111122223333:emails-dead.fifo \
  --destination-arn arn:aws:sqs:us-east-1:111122223333:emails.fifo
```

- Always name the destination. Without it, the redrive fails with `CouldNotDetermineMessageSource`, because SQS only knows where a message came from if SQS moved it there itself.
- The right destination is the queue that `jobsUrl` returns for the `queue` in the message. A redrive moves all messages to one destination, so give each kiq queue its own dead-letter queue. Then the destination is always the same.
- If kiq queues share a dead-letter queue, all their jobs go to the destination you name. A worker there sends each job on to its own queue, if its `jobsUrl` and its permissions cover that queue.
- For a queue with [priorities](#priorities), name any of its levels. The jobs run with the jobs of that level.
- A job starts over with all its attempts and no stalls. SQS also starts to count its receives at 1 again.
- Update all workers to a version with `deadLettersUrl` first. An older one drops the redriven jobs of a tracked queue.

On a queue with `tracking`, a redriven job only runs if its row still holds the same failure. kiq drops the message if you already ran the job again with `runNow()`, if a new job has its id, or if the row is gone. In the last case the worker emits an `error` about a minute later. **Rows of failed jobs are deleted after 7 days, so set `keepFailedMs` to more than 14 days.** With `keepFailedMs: 0`, or `removeOnFail: true` in the Bull and BullMQ layers, a redrive never runs the job.

On a queue without `tracking`, kiq can't check this. If you run a job with `runNow()` and also redrive it, it runs twice. After a redrive, `kiq.jobs` still lists the old failure until it expires.

#### Messages that kiq can't read

A message that kiq can't read never becomes a job. It comes back after each lease, and the worker emits an `error` each time, until SQS deletes it. Add a redrive policy to the jobs queue, so that SQS moves it to the dead-letter queue. SQS also only allows a redrive from a queue that such a policy names.

Set `maxReceiveCount` high, such as 100. SQS counts each receive, and the count adds up over all attempts of a job. A message is also received again when its worker died, when the worker couldn't give it back, or when its row wasn't there yet. With a low number, SQS takes away jobs that still have attempts left, so stay far above the `attempts` plus the `maxStalledCount` you use. The count only starts again when kiq [sends a new message](#how-retries-work).

With 100 receives and the default lease of 30 seconds, an unreadable message moves after about 50 minutes.

### Create the queues and the table

kiq never creates queues or tables, and doesn't need the permission to. The one exception is the temporary queues for [events](#events-from-every-process), if you turn those on. Create them with Terraform, CDK or the AWS console, and pass their URLs to `sqsBackend`. They can have any name.

|                       | Jobs queues                       | Delays queue  | Dead-letter queues, optional |
| --------------------- | --------------------------------- | ------------- | ---------------------------- |
| Type                  | FIFO, so the name ends in `.fifo` | Standard      | FIFO, as the jobs queues are |
| Maximum message size  | 1 MiB                             | 1 MiB         | 1 MiB                        |
| Message retention     | 14 days                           | 14 days       | 14 days                      |
| Deduplication scope   | Message group                     | Doesn't apply | Message group                |
| FIFO throughput limit | Per queue                         | Doesn't apply | Per queue                    |
| Encryption            | On                                | On            | On                           |
| Redrive policy        | None, or `maxReceiveCount` 100    | None          | None                         |
| Visibility timeout    | Any, kiq sets it on each receive  | Any           | Any                          |
| Receive wait time     | Any, kiq sets it on each receive  | Any           | Any                          |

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
  sqs_managed_sse_enabled   = true

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dead_letters[each.key].arn
    maxReceiveCount     = 100
  })
}

resource "aws_sqs_queue" "dead_letters" {
  for_each = toset(["emails", "webhooks"])

  name                      = "${each.key}-dead.fifo"
  fifo_queue                = true
  deduplication_scope       = "messageGroup"
  fifo_throughput_limit     = "perQueue"
  max_message_size          = 1048576
  message_retention_seconds = 1209600
  sqs_managed_sse_enabled   = true
}

resource "aws_cloudwatch_metric_alarm" "dead_letters" {
  for_each = aws_sqs_queue.dead_letters

  alarm_name          = "${each.key} has failed jobs"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = each.value.name }
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "notBreaching"
  alarm_actions       = [var.alerts_topic_arn]
}

resource "aws_sqs_queue" "delays" {
  name                      = "kiq-delays"
  max_message_size          = 1048576
  message_retention_seconds = 1209600
  sqs_managed_sse_enabled   = true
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
    actions   = ["sqs:SendMessage"]
    resources = [for queue in aws_sqs_queue.dead_letters : queue.arn]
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

data "aws_iam_policy_document" "redrive" {
  statement {
    actions = [
      "sqs:StartMessageMoveTask",
      "sqs:ReceiveMessage",
      "sqs:DeleteMessage",
      "sqs:GetQueueAttributes",
    ]
    resources = [for queue in aws_sqs_queue.dead_letters : queue.arn]
  }

  statement {
    actions   = ["sqs:SendMessage"]
    resources = [for queue in aws_sqs_queue.jobs : queue.arn]
  }
}

output "container_environment" {
  value = {
    JOBS_URLS         = jsonencode({ for name, queue in aws_sqs_queue.jobs : name => queue.url })
    DEAD_LETTERS_URLS = jsonencode({ for name, queue in aws_sqs_queue.dead_letters : name => queue.url })
    DELAYS_URL        = aws_sqs_queue.delays.url
    JOBS_TABLE        = aws_dynamodb_table.jobs.name
  }
}
```

`alerts_topic_arn` is the SNS topic that tells you about failed jobs. Give the `redrive` policy to the people who run failed jobs again, not to the workers.

Give the output to your container as environment variables, and read them in the app:

```ts
const { JOBS_URLS = '{}', DEAD_LETTERS_URLS = '{}', DELAYS_URL = '', JOBS_TABLE = '' } = process.env;

function readUrls(json: string): (queue: string) => string {
  const urls = new Map<string, string>(Object.entries(JSON.parse(json)));
  return (queue) => {
    const url = urls.get(queue);
    if (!url) throw new Error(`no SQS queue for ${queue}`);
    return url;
  };
}

sqsBackend({
  client: sqs,
  jobsUrl: readUrls(JOBS_URLS),
  deadLettersUrl: readUrls(DEAD_LETTERS_URLS),
  delaysUrl: DELAYS_URL,
  tracking: dynamoTracking({ client: dynamo, table: JOBS_TABLE }),
});
```

A queue with [priorities](#priorities) needs one entry in `JOBS_URLS` per level, such as `emails` and `emails-1`. One dead-letter queue is enough for all its levels.

#### In tests and local development

An emulator starts empty, so create the queues and the table from code there:

```ts
import { CreateTableCommand, UpdateTimeToLiveCommand } from '@aws-sdk/client-dynamodb';
import { CreateQueueCommand } from '@aws-sdk/client-sqs';
import { tableDefinition, ttlAttribute } from '@vonsteer/kiq/dynamodb';
import { jobsQueueAttributes } from '@vonsteer/kiq/sqs';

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

- The queues from `jobsUrl` are FIFO queues. Each job is a message group of its own, so jobs run in parallel, and one that is slow or waits for a retry doesn't hold up the others.
- `delaysUrl` is one standard queue for the delayed jobs of every kiq queue, because FIFO queues can't delay a single message. Any worker moves a job from there to its own queue when it is due.
- Don't use a redrive policy with a low `maxReceiveCount` to catch failed jobs. It takes a job away before its last attempt. Set [`deadLettersUrl`](#keep-failed-jobs-in-a-dead-letter-queue) instead.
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
- A retry costs one request to hide the message, or two if its wait isn't a whole number of seconds. Retries of jobs that fail at the same time share requests.
- A job over a rate limit is sent again, which costs requests. Use rate limits on slow queues.
- Rate limit windows follow the clock, so the first one can be shorter.

### Keep the newest jobs

`keepCompletedCount` and `keepFailedCount`, or a count in `removeOnComplete` and `removeOnFail` of the Bull and BullMQ layers, are off on SQS. They need an index and cost extra on each job. Keeping jobs by age is free, because DynamoDB TTL deletes them, so use `keepCompletedMs` and `keepFailedMs` if that is enough.

To turn the counts on, add the index to the table and set `keepCounts`:

```ts
sqsBackend({ ..., tracking: dynamoTracking({ client: dynamo, table: 'jobs', keepCounts: true }) });
```

```hcl
resource "aws_dynamodb_table" "jobs" {
  # everything from the example above, and:

  attribute {
    name = "keptIn"
    type = "S"
  }

  attribute {
    name = "finishedAt"
    type = "N"
  }

  global_secondary_index {
    name               = "kept"
    hash_key           = "keptIn"
    range_key          = "finishedAt"
    projection_type    = "INCLUDE"
    non_key_attributes = ["expiresAtMs"]
  }
}
```

In tests, `tableDefinition('jobs', { keepCounts: true })` has the index. You can add it to a table that is in use. Wait until it is active before you set `keepCounts`.

**Extra permission.** Workers need `dynamodb:Query` on `<table ARN>/index/kept`.

**Extra cost.** Each finished job with a count costs three more writes: one to add it to the index, and two to delete an old job from the table and the index. In `us-east-1` that is about $1.90 for each million jobs of up to 1 KB, on top of about $3.40 for the job itself. Deleting a bigger job costs one write for each KB. Jobs without a count cost nothing extra.

**Fewer jobs a second.** The deletes use the same partition key as the other writes of a queue. We expect about 330 jobs a second for each queue instead of 500. That follows from the DynamoDB limit, we didn't measure it.

It also works a little differently from the other backends:

- Only jobs that set a count are counted and deleted. Older ones, and jobs without a count, go by age.
- With a count over 10, only some jobs look for old ones, so a queue usually keeps up to about a tenth more.
- If the index or the permission is missing, jobs still finish, and the worker emits an `error`.

### Events from every process

[`kiq.events()`](events.md) is off on SQS. SQS gives each message to one receiver, so it needs an SNS topic to reach every process. This costs extra, needs more permissions, and lets kiq create queues. The [events of a worker](workers.md#events) are free and need none of this, so use those if each worker only has to hear about its own jobs.

To turn it on, create a FIFO topic, install `@aws-sdk/client-sns`, and pass `events`:

```ts
import { SNSClient } from '@aws-sdk/client-sns';
import { snsEvents } from '@vonsteer/kiq/sns';

const topicArn = 'arn:aws:sns:us-east-1:111122223333:kiq-events.fifo';

const backend = sqsBackend({ ..., events: snsEvents({ client: new SNSClient(), sqs, topicArn }) });
const kiq = createKiq({ backend, events: true });
```

Workers publish their events to the topic. Each process that listens creates a temporary SQS queue, subscribes it to the topic, and deletes both when it closes its last `kiq.events()`. The names of these queues start with `kiq-events-`, or with your own `queuePrefix`.

**Extra cost.** You pay for each message that a worker publishes, and again for each process that listens. In `us-east-1`:

| For each million jobs                     | Publishing | Each process that listens |
| ----------------------------------------- | ---------- | ------------------------- |
| At most, if every event is sent by itself | $0.60      | $3.02                     |
| A worker that runs 10 jobs a second       | $0.06      | $0.31                     |
| A worker that runs 100 jobs a second      | $0.01      | $0.03                     |

These are calculated from the prices, for jobs with two events, `active` and `completed`. SNS and SQS also charge for the data, which is a few cents for each million jobs. Each process that listens costs about $0.09 a month while nothing happens. A busy worker pays less for each job because kiq sends the events of half a second together.

All queues share the topic, so a process that listens to one quiet queue also pays for the events of the busy ones. Use a `kiq` and a topic of its own for a busy queue that nobody listens to, or leave `events` off there.

**Extra permissions.** Workers need the first line, and processes that listen need the other two:

| For                   | Actions                                                                                          | Resources                                     |
| --------------------- | ------------------------------------------------------------------------------------------------ | --------------------------------------------- |
| Workers               | `sns:Publish`                                                                                    | The topic                                     |
| Processes that listen | `sns:Subscribe`, `Unsubscribe`, `ListSubscriptionsByTopic`                                       | The topic                                     |
| Processes that listen | `sqs:CreateQueue`, `DeleteQueue`, `TagQueue`, `ListQueueTags`, `ReceiveMessage`, `DeleteMessage` | `arn:aws:sqs:<region>:<account>:kiq-events-*` |

The permission to delete covers every queue whose name starts with the prefix, so give no other queue such a name.

```hcl
resource "aws_sns_topic" "events" {
  name       = "kiq-events.fifo"
  fifo_topic = true
}

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

data "aws_iam_policy_document" "publish_events" {
  statement {
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.events.arn]
  }
}

data "aws_iam_policy_document" "listen_to_events" {
  statement {
    actions   = ["sns:Subscribe", "sns:Unsubscribe", "sns:ListSubscriptionsByTopic"]
    resources = [aws_sns_topic.events.arn]
  }

  statement {
    actions = [
      "sqs:CreateQueue",
      "sqs:DeleteQueue",
      "sqs:TagQueue",
      "sqs:ListQueueTags",
      "sqs:ReceiveMessage",
      "sqs:DeleteMessage",
    ]
    resources = [
      "arn:aws:sqs:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:kiq-events-*",
    ]
  }
}
```

It also works a little differently from the other backends:

- Events come in up to about a second late, because they wait half a second to be sent together.
- At most 100 processes can listen, which is the limit of a FIFO topic.
- Events of one worker come in order. Events of two workers about the same job can change places.
- If a process dies, its queue stays. The next process that starts to listen deletes queues that showed no sign of life for 5 minutes.
- Call `await backend.close()` before the process exits. It waits until the temporary queue is deleted.
- SNS doesn't encrypt a topic at rest unless you set a KMS key on it. Events never have the data of a job, but `retrying` and `failed` have the start of the error message.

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

| For                                  | Actions                                                                             | Resources                         |
| ------------------------------------ | ----------------------------------------------------------------------------------- | --------------------------------- |
| SQS, producers                       | `sqs:SendMessage`                                                                   | Each queue and the delays queue   |
| SQS, workers                         | `sqs:SendMessage`, `ReceiveMessage`, `DeleteMessage`, `ChangeMessageVisibility`     | Each queue and the delays queue   |
| SQS, workers, with `deadLettersUrl`  | `sqs:SendMessage`                                                                   | Each dead-letter queue            |
| SQS, to start a redrive              | `sqs:StartMessageMoveTask`, `ReceiveMessage`, `DeleteMessage`, `GetQueueAttributes` | Each dead-letter queue            |
| SQS, to start a redrive              | `sqs:SendMessage`                                                                   | Each queue you redrive to         |
| DynamoDB                             | `dynamodb:GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`                  | The table                         |
| DynamoDB, workers, with `keepCounts` | `dynamodb:Query`                                                                    | `<table ARN>/index/kept`          |
| SNS and SQS, for events              | See [Events from every process](#events-from-every-process)                         |                                   |
| S3 payloads                          | `s3:PutObject`, `s3:GetObject`                                                      | `arn:aws:s3:::<bucket>/<prefix>*` |

Workers send messages too, when they give a job back or [can't hide it for a retry](#how-retries-work). Customer-managed KMS keys need their own permissions.

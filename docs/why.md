# Why kiq

Most Node.js queues are tied to one kind of storage. Bull and BullMQ need Redis, and pg-boss needs Postgres. To change where jobs live, you have to rewrite every job.

- **Bull** only gets bug fixes now. Its authors recommend BullMQ, which also needs Redis.
- **Redis** keeps every job in memory. You pay for a server that fits your worst day, and when a backlog fills the memory, new jobs fail or old ones are dropped.
- **SQS** has no server to size, but it can't delay a message for more than 15 minutes, only removes duplicates for 5 minutes, and has no schedules, results or job counts. Every team builds these again.

kiq puts one API on top of all of them, with these features included. On SQS, some of them need a DynamoDB table. You can start on the database you have, and change the backend later without changing your tasks. If you use Bull or BullMQ, you change the imports and keep your processors.

## What each backend costs

<img src="../icons/costs-light.svg#only-light" alt="Cost of 10 million jobs a month on AWS: nothing extra on a Postgres you already run, $15 on SQS, $34 on SQS with DynamoDB, $37 to $52 on two small servers and $185 to $251 on two large ones"><img src="../icons/costs-dark.svg#only-dark" alt="Cost of 10 million jobs a month on AWS: nothing extra on a Postgres you already run, $15 on SQS, $34 on SQS with DynamoDB, $37 to $52 on two small servers and $185 to $251 on two large ones">

US dollars a month, for one queue and two worker processes:

| Backend                                     | 1 million jobs | 10 million | 100 million |
| ------------------------------------------- | -------------- | ---------- | ----------- |
| Postgres you already run, while it has room | 0              | 0          | 0           |
| SQS                                         | 1 to 2         | 2 to 15    | 16 to 151   |
| SQS with DynamoDB                           | 3 to 4         | 21 to 34   | 203 to 338  |
| Valkey, 2 × `cache.t4g.small`               | 37             | 37         | 37          |
| Redis, 2 × `cache.t4g.small`                | 47             | 47         | 47          |
| Postgres, `db.t4g.small` Multi-AZ           | 52             | 52         | 52          |
| Valkey, 2 × `cache.m7g.large`               | 185            | 185        | 185         |
| Redis, 2 × `cache.m7g.large`                | 231            | 231        | 231         |
| Postgres, `db.m7g.large` Multi-AZ           | 251            | 251        | 251         |

For SQS, the low number is for jobs that are sent in groups of 10, and the high number for jobs that are sent one at a time.

### What you can save

- **You have Redis only for jobs, and also run Postgres.** Move the jobs to Postgres and turn Redis off. You save the whole Redis bill.
- **You have two large Redis nodes and 10 million jobs a month.** SQS costs at least $196 a month less, with or without DynamoDB.
- **You want to stay on Redis.** The same nodes cost 20% less with Valkey, and kiq runs on both.

### When SQS is cheaper

SQS can handle a lot of traffic: one worker process ran 2,500 jobs a second in our tests. The price is what changes. You pay for each job on SQS, and for the size of the server on Valkey.

SQS costs less than two Valkey nodes up to about this many jobs, as an average over the whole month:

| Instead of                          | Jobs sent       | SQS                            | SQS with DynamoDB       |
| ----------------------------------- | --------------- | ------------------------------ | ----------------------- |
| 2 × `cache.t4g.small`, $37 a month  | One at a time   | 24 million a month, 9 a second | 11 million, 4 a second  |
| 2 × `cache.t4g.small`, $37 a month  | In groups of 10 | 240 million, 90 a second       | 18 million, 7 a second  |
| 2 × `cache.m7g.large`, $185 a month | One at a time   | 120 million, 45 a second       | 55 million, 20 a second |
| 2 × `cache.m7g.large`, $185 a month | In groups of 10 | 1.2 billion, 460 a second      | 90 million, 35 a second |

Only the average counts, so peaks cost nothing extra on SQS. A peak of 2,500 jobs a second for 10 minutes is 1.5 million jobs, which cost $0.23 to $2.25. On Valkey, you pay all month for a server that can hold that peak. With DynamoDB, split a peak like this over [several queues](#how-fast-each-backend-is).

### How we counted

- On-demand list prices in `us-east-1`, December 2026, without the free tier, taxes, data transfer, backups or your workers. Check [SQS](https://aws.amazon.com/sqs/pricing/), [DynamoDB](https://aws.amazon.com/dynamodb/pricing/on-demand/), [ElastiCache](https://aws.amazon.com/elasticache/pricing/) and [RDS](https://aws.amazon.com/rds/postgresql/pricing/) for today's prices.
- We counted the requests kiq makes. A job takes 3 SQS requests alone, or 3 for every 10 jobs in a group. With DynamoDB it also takes 3 writes.
- DynamoDB charges for each KB of the job, its data included. A job of 4 KB costs 4 times as much in writes. Queues that you don't [track](backends.md#choose-what-to-track) make no writes.
- More queues, workers, retries and [priority levels](backends.md#priorities) add requests. An idle worker costs about $0.13 a month per queue.
- We tested speed on the large servers, not on the small ones.

## How fast each backend is

Measured on ECS Fargate in the same region, with jobs that do nothing and servers of the `m7g.large` size:

| Backend           | From sent to started, median | Jobs a second, one worker process              |
| ----------------- | ---------------------------- | ---------------------------------------------- |
| Valkey            | 1.1 ms                       | 12,000                                         |
| Postgres          | 4 to 5 ms                    | 1,600 to 4,000                                 |
| SQS               | 13 ms                        | 2,500                                          |
| SQS with DynamoDB | 19 ms                        | 500 for each queue, with any number of workers |

The 500 is a limit for each queue, not for your app. DynamoDB takes 1,000 writes a second for one partition key, and all jobs of a queue share a key. Queues don't share it, so 10 queues have room for about 5,000 jobs a second. We worked that out from the limit and didn't measure it. [Issue 22](https://github.com/vonsteer/kiq/issues/22) is about splitting one busy queue for you.

In the same test, Bull started a job in 1.0 ms and BullMQ in 1.2 ms on Valkey, and they ran 11,000 and 16,000 jobs a second.

## Monitoring and scaling

SQS sends the numbers you need about a queue to CloudWatch every minute, [at no charge](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/monitoring-using-cloudwatch.html):

| You want to know                   | CloudWatch metric                       |
| ---------------------------------- | --------------------------------------- |
| How many jobs wait for a worker    | `ApproximateNumberOfMessagesVisible`    |
| How long the oldest one has waited | `ApproximateAgeOfOldestMessage`         |
| How many jobs workers hold         | `ApproximateNumberOfMessagesNotVisible` |

You can set an alarm on them, or [scale an ECS service on the backlog of each task](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/service-autoscaling-queue.html), without code of your own. This works with and without DynamoDB, because the jobs wait in SQS either way.

The metrics of ElastiCache, RDS and DynamoDB are about the server or the table, such as its memory, CPU or requests. They don't know what a queue is. To scale on a backlog there, you have to run something that reads `kiq.counts` and sends the number to CloudWatch.

Three things to know on SQS:

- Failed jobs aren't in these metrics. Count them with the `failed` event of the worker.
- Keep at least one worker running. Workers also move delayed jobs and retries to their queue when they are due.
- Lambda can scale on SQS too, but a kiq worker has to keep running, so run it on a service such as ECS.

## Which one to pick

| You have                                                           | Use               |
| ------------------------------------------------------------------ | ----------------- |
| Postgres with room to spare                                        | Postgres          |
| AWS, and traffic with peaks or quiet hours                         | SQS               |
| The same, and you need to list, count or cancel jobs               | SQS with DynamoDB |
| AWS, and workers that scale with the backlog                       | SQS               |
| More jobs than in the table above, or a need for the fastest start | Valkey            |

[Backends](backends.md) has the setup and the limits of each one.

## Where the name comes from

kiq is inspired by [taskiq](https://github.com/taskiq-python/taskiq), a task queue for Python. There you also define a task as a typed function, send it with `.kiq()`, and choose where jobs live. We didn't find a good option like it in TypeScript, so we built one, and the name is a nod to it. kiq is a separate project and shares no code with taskiq.

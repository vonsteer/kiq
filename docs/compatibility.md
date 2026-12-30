# Compatibility with Bull and BullMQ

`@vonsteer/kiq/bull` and `@vonsteer/kiq/bullmq` throw `KiqUnsupportedError`, with the name of the feature, for everything marked "No". The same scenarios run on Bull 4.16.5, on BullMQ 6.9.8 and on kiq in `npm run test:diff`, and the test fails on any difference that isn't listed.

| Feature                                         | Bull 4           | BullMQ 6            | kiq               | Proof                                                                                                                                | Notes                                                    |
| ----------------------------------------------- | ---------------- | ------------------- | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------- |
| Named jobs and processors                       | Yes              | Yes                 | Yes               | [test](../test/compat-bull.test.ts)                                                                                                  |                                                          |
| Payload types                                   | By hand          | By hand             | Yes               | [test](../test/task.test-d.ts)                                                                                                       | Inferred from the handler                                |
| Delayed jobs                                    | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/delayed.ts)                                                                             |                                                          |
| Priority                                        | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/priority.ts)                                                                            |                                                          |
| LIFO                                            | Yes              | Yes                 | No                |                                                                                                                                      |                                                          |
| `attempts` with fixed or exponential `backoff`  | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/fixed-backoff.ts), [test](../test/differential/bullmq/scenarios/exponential-backoff.ts) |                                                          |
| `jitter` in `backoff`                           | No               | Yes                 | Yes               | [test](../test/worker.test.ts)                                                                                                       |                                                          |
| Custom backoff function                         | Yes              | Yes                 | No                |                                                                                                                                      |                                                          |
| `UnrecoverableError`                            | No               | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/unrecoverable.ts)                                                                       |                                                          |
| `jobId` dedupe                                  | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/dedupe.ts)                                                                              |                                                          |
| `deduplication` option                          | No               | Yes                 | No                |                                                                                                                                      |                                                          |
| `removeOnComplete`, `removeOnFail` as a boolean | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/remove-on-complete.ts)                                                                  |                                                          |
| ... as `{ age }`                                | Yes              | Yes                 | Yes               | [test](../test/compat-bullmq.test.ts)                                                                                                |                                                          |
| ... as a count                                  | Yes              | Yes                 | Accepted          | [test](../test/compat-bull.test.ts)                                                                                                  | Only a count of 0 has an effect. See below               |
| Time limit per job                              | `timeout`        | No                  | `timeoutMs`       | [test](../test/differential/bull/scenarios/timeout.ts)                                                                               | Aborts `ctx.signal`                                      |
| Rate limit per queue                            | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/rate-limit.ts)                                                                          |                                                          |
| Rate limit per group                            | No               | Pro only            | No                |                                                                                                                                      |                                                          |
| Repeat jobs, cron and `every`                   | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/repeat.ts), [test](../test/scheduler.test.ts)                                           | No leader needed                                         |
| List and remove repeat jobs by key              | Yes              | `getJobSchedulers`  | Bull only         | [test](../test/differential/bull/scenarios/repeat.ts)                                                                                | Only the ones this process added                         |
| Stalled job recovery                            | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/stalled.ts)                                                                             |                                                          |
| Graceful shutdown                               | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/graceful-close.ts), [test](../test/differential/bullmq/scenarios/forced-close.ts)       |                                                          |
| Worker events                                   | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/mixed-states.ts)                                                                        | `active`, `completed`, `failed`, `stalled`               |
| Global events, `QueueEvents`                    | Yes              | Yes                 | No                |                                                                                                                                      |                                                          |
| Wait for a result                               | `job.finished()` | `waitUntilFinished` | `handle.result()` | [test](../test/kiq.test.ts)                                                                                                          | Polls. `job.finished()` works in `@vonsteer/kiq/bull`    |
| `getJob`, `getJobs`, `getJobCounts`             | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/mixed-states.ts)                                                                        |                                                          |
| Remove a waiting job                            | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/remove-waiting.ts)                                                                      |                                                          |
| Pause and resume a worker or a queue            | Yes              | Yes                 | Yes               | [test](../test/differential/bull/scenarios/pause.ts), [test](../test/differential/bullmq/scenarios/pause.ts)                         | Other processes pause a queue within 5 s                 |
| Retry or promote by hand                        | Yes              | Yes                 | Yes               | [test](../test/differential/bull/scenarios/run-by-hand.ts), [test](../test/differential/bullmq/scenarios/run-by-hand.ts)             | Not for completed jobs. A retry starts the attempts over |
| Job progress                                    | Yes              | Yes                 | Yes               | [test](../test/differential/bull/scenarios/progress.ts), [test](../test/differential/bullmq/scenarios/progress.ts)                   | Only written by the processor of the job                 |
| `job.discard`                                   | Yes              | No                  | Yes               | [test](../test/differential/bull/scenarios/update-and-discard.ts)                                                                    | `ctx.discard()` in a task                                |
| Change the data of a running job                | `job.update`     | `updateData`        | Yes               | [test](../test/differential/bull/scenarios/update-and-discard.ts)                                                                    | Only from the processor of the job                       |
| Job logs                                        | Yes              | Yes                 | No                |                                                                                                                                      |                                                          |
| Flows                                           | No               | Yes                 | No                |                                                                                                                                      |                                                          |
| Sandboxed processors                            | Yes              | Yes                 | No                |                                                                                                                                      |                                                          |
| Send in a database transaction                  | No               | No                  | Postgres          | [test](../test/postgres.test.ts)                                                                                                     |                                                          |
| Middleware and tracing                          | No               | `telemetry`         | Yes               | [test](../test/kiq.test.ts)                                                                                                          |                                                          |
| Large payloads in S3                            | No               | No                  | Yes               | [test](../test/s3.test.ts)                                                                                                           |                                                          |
| Dashboards                                      | Yes              | Yes                 | No                |                                                                                                                                      |                                                          |
| NestJS module                                   | `@nestjs/bull`   | `@nestjs/bullmq`    | Yes               | [test](../test/nestjs-bull.test.ts), [test](../test/nestjs-bullmq.test.ts)                                                           |                                                          |

## What behaves differently

These differences don't throw, so read them before you migrate.

### Against both

- Finished jobs expire. Bull and BullMQ keep them until you remove them. kiq keeps completed jobs for 1 day and failed jobs for 7 days. Set `removeOnComplete: { age }` and `removeOnFail: { age }`, in seconds, to change it. A count such as `removeOnFail: 100` is accepted, but kiq doesn't limit how many jobs it keeps.
- Stalled jobs come back when the lease ends (`lockDuration`). Bull and BullMQ need two or three rounds of `stalledInterval`.
- A forced close gives jobs back at once. Bull and BullMQ wait for the lock to expire, and then report the job as stalled.
- A paused queue stops within 5 seconds in other processes, and at once in the process that pauses it. Its jobs stay `waiting`, so counts have no `paused` jobs.
- Schedules live in your code and aren't saved in the storage. Every process that adds one has to remove it: `removeRepeatable`, `removeRepeatableByKey` and `removeJobScheduler` only reach the process that calls them, and `getRepeatableJobs` only lists what this process added. When you delete a schedule from your code, at most one job that was already queued still runs.
- `job.retry()` and `queue.retryJobs()` give a job all its `attempts` again. Bull and BullMQ give it one more. Their `count` option has no effect.

### Against Bull

- Rate limits use fixed windows. Jobs over the limit start together in the next window. Bull spreads them out.

### Against BullMQ

- An `every` scheduler first runs at the next multiple of `every`. BullMQ runs the first job at once.

### On some backends

- On SQS, priorities need [a queue for each level](backends.md#priorities). Without them, a job with a `priority` is refused.
- On SQS, rate limit windows follow the clock, so the first one can be shorter. A job over the limit goes to the back of the queue.
- On SQS, `addBulk` sends its jobs at the same time. If one of them can't be sent, the others still are.
- SQS queues [without tracking](backends.md#choose-what-to-track) can't read, count or cancel jobs. Without a table at all, a queue can't be paused either, but a worker can.

## Options without effect

These tune Redis in Bull and BullMQ. kiq accepts and ignores them, so you can leave them in place:

- `@vonsteer/kiq/bull`: `prefix`, and the settings `stalledInterval`, `lockRenewTime`, `guardInterval`, `retryProcessDelay` and `drainDelay`.
- `@vonsteer/kiq/bullmq`: `prefix`, `skipVersionCheck`, `stalledInterval`, `drainDelay`, `lockRenewTime`, `runRetryDelay` and `skipStalledCheck`.

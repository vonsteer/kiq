# Compatibility with Bull and BullMQ

`@vonsteer/kiq/bull` and `@vonsteer/kiq/bullmq` throw `KiqUnsupportedError`, with the name of the feature, for everything marked "No". The same scenarios run on Bull 4.16.5, on BullMQ 6.9.8 and on kiq in `npm run test:diff`, and the test fails on any difference that isn't listed.

| Feature                                         | Bull 4           | BullMQ 6            | kiq               | Proof                                                                                                                                | Notes                                                 |
| ----------------------------------------------- | ---------------- | ------------------- | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------- |
| Named jobs and processors                       | Yes              | Yes                 | Yes               | [test](../test/compat-bull.test.ts)                                                                                                  |                                                       |
| Payload types                                   | By hand          | By hand             | Yes               | [test](../test/task.test-d.ts)                                                                                                       | Inferred from the handler                             |
| Delayed jobs                                    | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/delayed.ts)                                                                             | Up to 14 days on SQS                                  |
| Priority                                        | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/priority.ts)                                                                            | Throws on SQS                                         |
| LIFO                                            | Yes              | Yes                 | No                |                                                                                                                                      |                                                       |
| `attempts` with fixed or exponential `backoff`  | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/fixed-backoff.ts), [test](../test/differential/bullmq/scenarios/exponential-backoff.ts) |                                                       |
| Custom backoff function                         | Yes              | Yes                 | No                |                                                                                                                                      |                                                       |
| `UnrecoverableError`                            | No               | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/unrecoverable.ts)                                                                       |                                                       |
| `jobId` dedupe                                  | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/dedupe.ts)                                                                              |                                                       |
| `deduplication` option                          | No               | Yes                 | No                |                                                                                                                                      |                                                       |
| `removeOnComplete`, `removeOnFail` as a boolean | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/remove-on-complete.ts)                                                                  |                                                       |
| ... as `{ age }`                                | No               | Yes                 | Yes               | [test](../test/compat-bullmq.test.ts)                                                                                                |                                                       |
| ... as a count                                  | Yes              | Yes                 | No                |                                                                                                                                      |                                                       |
| Time limit per job                              | `timeout`        | No                  | `timeoutMs`       | [test](../test/differential/bull/scenarios/timeout.ts)                                                                               | Aborts `ctx.signal`                                   |
| Rate limit per queue                            | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/rate-limit.ts)                                                                          |                                                       |
| Rate limit per group                            | No               | Pro only            | No                |                                                                                                                                      |                                                       |
| Repeat jobs, cron and `every`                   | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/repeat.ts), [test](../test/scheduler.test.ts)                                           | No leader needed                                      |
| Stalled job recovery                            | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/stalled.ts)                                                                             |                                                       |
| Graceful shutdown                               | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/graceful-close.ts), [test](../test/differential/bullmq/scenarios/forced-close.ts)       |                                                       |
| Worker events                                   | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/mixed-states.ts)                                                                        | `active`, `completed`, `failed`, `stalled`            |
| Global events, `QueueEvents`                    | Yes              | Yes                 | No                |                                                                                                                                      |                                                       |
| Wait for a result                               | `job.finished()` | `waitUntilFinished` | `handle.result()` | [test](../test/kiq.test.ts)                                                                                                          | Polls. `job.finished()` works in `@vonsteer/kiq/bull` |
| `getJob`, `getJobs`, `getJobCounts`             | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/mixed-states.ts)                                                                        |                                                       |
| Remove a waiting job                            | Yes              | Yes                 | Yes               | [test](../test/differential/bullmq/scenarios/remove-waiting.ts)                                                                      |                                                       |
| Pause and resume                                | Yes              | Yes                 | No                |                                                                                                                                      |                                                       |
| Retry or promote by hand                        | Yes              | Yes                 | No                |                                                                                                                                      |                                                       |
| Job progress and logs                           | Yes              | Yes                 | No                |                                                                                                                                      |                                                       |
| Flows                                           | No               | Yes                 | No                |                                                                                                                                      |                                                       |
| Sandboxed processors                            | Yes              | Yes                 | No                |                                                                                                                                      |                                                       |
| Middleware and tracing                          | No               | `telemetry`         | Yes               | [test](../test/kiq.test.ts)                                                                                                          |                                                       |
| Large payloads in S3                            | No               | No                  | Yes               | [test](../test/s3.test.ts)                                                                                                           |                                                       |
| Dashboards                                      | Yes              | Yes                 | No                |                                                                                                                                      |                                                       |
| NestJS module                                   | `@nestjs/bull`   | `@nestjs/bullmq`    | Yes               | [test](../test/nestjs-bull.test.ts), [test](../test/nestjs-bullmq.test.ts)                                                           |                                                       |

## What behaves differently

These differences don't throw, so read them before you migrate.

### Against both

- **Finished jobs expire.** Bull and BullMQ keep them until you remove them. kiq keeps completed jobs for 1 day and failed jobs for 7 days. With `@vonsteer/kiq/bullmq`, set `removeOnComplete: { age }` and `removeOnFail: { age }`, in seconds, to change it.
- **Idle workers poll.** Bull and BullMQ are told about a new job. An idle kiq worker looks after 1 s, and then up to every 5 s, so a job on a quiet queue can start up to 5 s late. This includes delayed jobs and retries. Set `createKiq({ backend, idleWait: { minMs: 50, maxMs: 500 } })` for a faster start and more requests to the backend.
- **Stalled jobs come back when the lease ends** (`lockDuration`). Bull and BullMQ need two or three rounds of `stalledInterval`.
- **A forced close gives jobs back at once.** Bull and BullMQ wait for the lock to expire, and then report the job as stalled.
- **Schedules live in your code, not in the storage.** Every process that adds one has to remove it: `removeRepeatable` and `removeJobScheduler` only reach the process that calls them.

### Against Bull

- **Rate limits use fixed windows.** Jobs over the limit start together in the next window. Bull spreads them out.

### Against BullMQ

- **An `every` scheduler first runs at the next multiple of `every`.** BullMQ runs the first job at once.

### On some backends

- **DynamoDB, and SQS with it:** rate limit windows follow the clock, so the first one can be shorter.
- **SQS:** order isn't guaranteed, and delays are whole seconds. A schedule's slot that is already due can still run once after you remove the schedule.

## Options without effect

These tune Redis in Bull and BullMQ. kiq accepts and ignores them, so you can leave them in place:

- **`@vonsteer/kiq/bull`:** `prefix`, and the settings `stalledInterval`, `lockRenewTime`, `guardInterval`, `retryProcessDelay` and `drainDelay`.
- **`@vonsteer/kiq/bullmq`:** `prefix`, `skipVersionCheck`, `stalledInterval`, `drainDelay`, `lockRenewTime`, `runRetryDelay` and `skipStalledCheck`.

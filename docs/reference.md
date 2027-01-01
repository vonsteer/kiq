# API reference

Your editor shows the types and a short description of everything here.

## `createKiq(options)`

| Option         | What it is                                                                  |
| -------------- | --------------------------------------------------------------------------- |
| `backend`      | Where jobs live. See [Backends](backends.md)                                |
| `payloadStore` | Where [big payloads](big-payloads.md) go                                    |
| `middleware`   | Wraps sending and running. See [Tracing](tracing.md)                        |
| `logger`       | An object with `debug`, `info`, `warn` and `error`. `console` if left out   |
| `idleWait`     | `{ minMs, maxMs }` between looks at an empty queue. 1 s and 5 s if left out |
| `events`       | `true` lets workers send [events](events.md) to other processes             |

## `Kiq`

| Method                                      | What it does                                                               |
| ------------------------------------------- | -------------------------------------------------------------------------- |
| `task(name, options?, handler)`             | Registers a handler and returns a [task](tasks.md)                         |
| `add({ queue, name, data, opts?, meta? })`  | Sends a job by name                                                        |
| `flow({ task, data, opts?, children? })`    | Sends a job that waits for its children. See [Flows](flows.md)             |
| `childResults({ queue, id })`               | Reads what the children of a job returned                                  |
| `handle({ queue, id })`                     | Returns the handle of a job                                                |
| `get({ queue, id })`                        | Reads a job, or returns `null`                                             |
| `jobs({ queue, state, limit? })`            | Lists jobs in one state, oldest first. 50 if `limit` is left out           |
| `counts({ queue })`                         | Counts the jobs in each state                                              |
| `queue(name, { rateLimit })`                | Sets a [rate limit](workers.md#rate-limits)                                |
| `pause({ queue })`, `resume({ queue })`     | [Pauses](workers.md#pause) a queue in every process                        |
| `pausedQueues()`                            | Lists the paused queues                                                    |
| `events({ queue })`                         | Listens to the [events](events.md) of a queue from every process           |
| `schedule(task, data, { name, cron, tz? })` | Adds a [schedule](schedules.md). Takes `every` in place of `cron` and `tz` |
| `unschedule(name)`                          | Stops a schedule in this process and removes its next job                  |
| `worker(options)`                           | Creates a [worker](workers.md)                                             |
| `startScheduler()`, `stopScheduler()`       | Runs schedules in a process without a worker                               |

## `Task`

| Member                | What it does                                        |
| --------------------- | --------------------------------------------------- |
| `kiq(data, options?)` | Sends a job. See the [options](tasks.md#send-a-job) |
| `name`, `queue`       | What you passed to `kiq.task`                       |

## `JobHandle`

| Member                          | What it does                                             |
| ------------------------------- | -------------------------------------------------------- |
| `id`, `queue`                   | Which job this is                                        |
| `state()`                       | Returns the state, or `null` if the job is gone          |
| `result({ timeout?, pollMs? })` | Waits for the result, 30 s if `timeout` is left out      |
| `cancel()`                      | Removes a waiting or delayed job. Returns whether it did |
| `runNow()`                      | Runs a delayed or failed job now. Returns whether it did |

## `ctx`

The second argument of a handler.

| Member                     | What it is                                                            |
| -------------------------- | --------------------------------------------------------------------- |
| `job`                      | The whole job, with `id`, `data`, `progress`, `meta` and `lastError`  |
| `attempt`                  | Starts at 1                                                           |
| `signal`                   | Aborts at `timeoutMs`, on shutdown and when another worker takes over |
| `log`                      | The `logger` of `createKiq`                                           |
| `updateProgress(progress)` | Saves progress for the next attempt                                   |
| `updateData(data)`         | Changes the data for the next attempt                                 |
| `childResults()`           | Reads what the [children](flows.md) of this job returned              |
| `discard()`                | Allows no more attempts if this one fails                             |

## `Worker`

| Member                | What it does                                                                |
| --------------------- | --------------------------------------------------------------------------- |
| `start()`             | Starts to take jobs                                                         |
| `pause()`, `resume()` | Pauses this worker only                                                     |
| `close(timeoutMs?)`   | [Shuts down](workers.md#shut-down)                                          |
| `on(event, listener)` | `active`, `completed`, `retrying`, `failed`, `stalled`, `progress`, `error` |

## Errors

Each has a `code`, so you can check it without the class.

| Error                     | `code`                  | When                                                                    |
| ------------------------- | ----------------------- | ----------------------------------------------------------------------- |
| `KiqUnsupportedError`     | `KIQ_UNSUPPORTED`       | kiq or the backend doesn't have the feature                             |
| `KiqTimeoutError`         | `KIQ_TIMEOUT`           | A handler or `result()` ran out of time                                 |
| `KiqJobFailedError`       | `KIQ_JOB_FAILED`        | `result()` of a job that failed or is gone                              |
| `KiqPayloadTooLargeError` | `KIQ_PAYLOAD_TOO_LARGE` | The payload is over the limit of the backend                            |
| `KiqCorruptJobError`      | `KIQ_CORRUPT_JOB`       | A stored job can't be read                                              |
| `UnrecoverableError`      | `KIQ_UNRECOVERABLE`     | You throw it to [fail without retries](retries.md#fail-without-retries) |

## Packages

| Import                        | What is in it                                      | Install                                                                    |
| ----------------------------- | -------------------------------------------------- | -------------------------------------------------------------------------- |
| `@vonsteer/kiq`               | `createKiq`, `memoryBackend`, errors and types     |                                                                            |
| `@vonsteer/kiq/postgres`      | `postgresBackend`, `migrations`                    | `pg`                                                                       |
| `@vonsteer/kiq/redis`         | `redisBackend`                                     | `ioredis`                                                                  |
| `@vonsteer/kiq/valkey`        | `valkeyBackend`                                    | `iovalkey`                                                                 |
| `@vonsteer/kiq/sqs`           | `sqsBackend`                                       | `@aws-sdk/client-sqs` and `@aws-sdk/lib-dynamodb`, also without `tracking` |
| `@vonsteer/kiq/sns`           | `snsEvents`                                        | `@aws-sdk/client-sns` and `@aws-sdk/client-sqs`                            |
| `@vonsteer/kiq/s3`            | `s3Payloads`                                       | `@aws-sdk/client-s3`                                                       |
| `@vonsteer/kiq/dashboard`     | `createDashboard`. See [Dashboard](dashboard.md)   |                                                                            |
| `@vonsteer/kiq/bull`          | `Queue` and `Job` of Bull                          |                                                                            |
| `@vonsteer/kiq/bullmq`        | `Queue`, `Worker`, `Job`, ... of BullMQ            |                                                                            |
| `@vonsteer/kiq/nestjs/bull`   | `BullModule`, `Processor`, ... of `@nestjs/bull`   | `@nestjs/common`, `@nestjs/core`                                           |
| `@vonsteer/kiq/nestjs/bullmq` | `BullModule`, `Processor`, ... of `@nestjs/bullmq` | `@nestjs/common`, `@nestjs/core`                                           |

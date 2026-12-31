<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/icons/logo-dark.svg">
  <img src="docs/icons/logo-light.svg" alt="kiq" width="200">
</picture>

**A typed job queue for Node.js that runs on Postgres, Redis, Valkey or SQS**

[![npm](https://img.shields.io/npm/v/%40vonsteer%2Fkiq?color=7c3aed)](https://www.npmjs.com/package/@vonsteer/kiq)
[![CI](https://github.com/vonsteer/kiq/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/vonsteer/kiq/actions/workflows/ci.yml?query=branch%3Amain)
[![coverage](https://img.shields.io/badge/coverage-100%25-brightgreen)](vitest.config.ts)
[![node](https://img.shields.io/node/v/%40vonsteer%2Fkiq)](package.json)
[![license](https://img.shields.io/npm/l/%40vonsteer%2Fkiq)](LICENSE)

[Why kiq](docs/why.md) · [Getting started](docs/getting-started.md) · [Guide](docs/tasks.md) · [Backends](docs/backends.md) · [From Bull](docs/migrating-from-bull.md) · [From BullMQ](docs/migrating-from-bullmq.md) · [API](docs/reference.md)

</div>

**Run 10 million jobs a month for $15 on SQS, or for nothing extra on a Postgres you already run, if it has room.** Two large Redis nodes cost $231 a month, busy or idle.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/icons/costs-dark.svg">
  <img src="docs/icons/costs-light.svg" alt="Cost of 10 million jobs a month on AWS: nothing extra on a Postgres you already run, $15 on SQS, $34 on SQS with DynamoDB, $37 to $52 on two small servers and $185 to $251 on two large ones" width="740">
</picture>

[See how we counted](docs/why.md#how-we-counted), and [when a server is cheaper](docs/why.md#when-sqs-is-cheaper).

```ts
const sendEmail = kiq.task('send-email', async ({ to }: { to: string }) => {
  await mailer.send(to);
});

await sendEmail.kiq({ to: 'ada@example.com' });
```

- 🧩 **Typed.** `sendEmail.kiq()` only accepts what the handler takes, and results have the type it returns.
- 🔌 **Runs on what you have.** Change the backend and keep your tasks. You pass in your own client, so kiq never reads credentials.
- 🔁 **Drop-in for Bull and BullMQ.** [Change the imports](#replace-bull-or-bullmq) and keep your processors, also with NestJS.
- 🔒 **Transactions.** On Postgres, a job can commit together with your own data.
- 📦 **Complete.** Retries, schedules, rate limits, time limits, pause and [more](#features).

## Why kiq

Bull and BullMQ need Redis, and pg-boss needs Postgres. With kiq you choose where jobs live, and can change it later without rewriting them. That choice decides most of the bill.

- SQS has no server to pay for. You pay for each job, so quiet hours cost almost nothing.
- SQS reports the backlog of each queue to CloudWatch for free, so you can set alarms and scale ECS services on it. With Redis or Valkey you have to build that.
- If you already run Postgres and it has room, you can turn off the Redis that only holds jobs.
- SQS ran 2,500 jobs a second with one worker process in our tests. Two large Valkey nodes only cost less from about 120 million jobs a month, or 1.2 billion if you send them in groups of 10.

[Why kiq](docs/why.md) has the prices at other volumes and how fast each backend is.

The name and the `.kiq()` call are inspired by [taskiq](https://github.com/taskiq-python/taskiq), a task queue for Python. We didn't find a good option like it in TypeScript, so we built one.

## Quick start

```sh
npm install @vonsteer/kiq pg
```

```ts
import { createKiq } from '@vonsteer/kiq';
import { migrations, postgresBackend } from '@vonsteer/kiq/postgres';
import pg from 'pg';

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
for (const sql of migrations()) await pool.query(sql); // once

const kiq = createKiq({ backend: postgresBackend({ pool }) });

const greet = kiq.task(
  'greet',
  { attempts: 5, backoff: { type: 'exponential', delay: 1_000 } },
  (name: string) => {
    return `Hello ${name}`;
  },
);

const worker = kiq.worker({ concurrency: 10 });
worker.on('failed', (job, error) => console.error(job.id, error));
await worker.start();

const handle = await greet.kiq('Ada');
console.log(await handle.result({ timeout: 10_000 })); // Hello Ada

await worker.close();
await pool.end();
```

> [!IMPORTANT]
> A job can run more than once. A retry runs the whole handler again, and so does another worker when the first one dies. Write handlers that are safe to repeat. The same is true of Bull and BullMQ.

## Features

| Feature                                                             | Example                                                           |
| ------------------------------------------------------------------- | ----------------------------------------------------------------- |
| [Retries with backoff and jitter](docs/retries.md)                  | `{ attempts: 5, backoff: { type: 'exponential', delay: 1_000 } }` |
| [Delays](docs/tasks.md#send-a-job)                                  | `task.kiq(data, { delay: 60_000 })`                               |
| [Send a job only once](docs/tasks.md#send-a-job-only-once)          | `task.kiq(data, { jobId: 'welcome:42' })`                         |
| [Only one job at a time](docs/tasks.md#send-a-job-only-once)        | `task.kiq(data, { deduplication: { id: 'refresh' } })`            |
| [Priorities](docs/tasks.md#send-a-job)                              | `task.kiq(data, { priority: 1 })`                                 |
| [Keep the newest finished jobs](docs/tasks.md#keep-the-newest-jobs) | `task.kiq(data, { keepCompletedCount: 100 })`                     |
| [Results, cancel and run now](docs/tasks.md#follow-a-job)           | `await handle.result()`                                           |
| [Progress that a retry can read](docs/tasks.md#save-progress)       | `await ctx.updateProgress(50)`                                    |
| [Postgres transactions](docs/tasks.md#send-inside-a-transaction)    | `backend.inTransaction(client, () => task.kiq(data))`             |
| [Cron and interval schedules](docs/schedules.md)                    | `kiq.schedule(task, data, { name: 'daily', cron: '0 8 * * *' })`  |
| [Rate limits](docs/workers.md#rate-limits)                          | `kiq.queue('api', { rateLimit: { max: 4, durationMs: 15_000 } })` |
| [Time limits](docs/retries.md#time-limits)                          | `{ timeoutMs: 30_000 }`                                           |
| [Pause a queue](docs/workers.md#pause)                              | `await kiq.pause({ queue: 'api' })`                               |
| [Dashboard](docs/dashboard.md)                                      | `app.use('/queues', createDashboard({ kiq, queues, authorize }))` |
| [Graceful shutdown](docs/workers.md#shut-down)                      | `await worker.close()`                                            |
| [Events from every process](docs/events.md)                         | `kiq.events({ queue: 'api' }).on('completed', listener)`          |
| [Jobs that wait for other jobs](docs/flows.md)                      | `kiq.flow({ task, data, children: [{ task: step, data }] })`      |
| [Payloads over the limit, in S3](docs/big-payloads.md)              | `s3Payloads({ client, bucket })`                                  |
| [OpenTelemetry tracing](docs/tracing.md)                            | `createKiq({ backend, middleware: [tracing] })`                   |
| [Tests without a database](docs/testing.md)                         | `memoryBackend()`                                                 |

## Backends

| Backend                       | Setup                                                                 | New jobs reach an idle worker |
| ----------------------------- | --------------------------------------------------------------------- | ----------------------------- |
| Postgres                      | `postgresBackend({ pool })` from `@vonsteer/kiq/postgres`             | At once, through `NOTIFY`     |
| Redis, single or cluster      | `redisBackend({ client })` from `@vonsteer/kiq/redis`                 | At once, through pub/sub      |
| Valkey, single or cluster     | `valkeyBackend({ client })` from `@vonsteer/kiq/valkey`               | At once, through pub/sub      |
| SQS, with or without DynamoDB | `sqsBackend({ client, jobsUrl, delaysUrl })` from `@vonsteer/kiq/sqs` | At once, through long polling |
| Memory, for tests             | `memoryBackend()` from `@vonsteer/kiq`                                | At once                       |

kiq doesn't create tables or SQS queues, so you can use Terraform or your own migrations. [Backends](docs/backends.md) has the setup, limits and IAM permissions of each one.

## Replace Bull or BullMQ

```diff
-import { Queue, Worker } from 'bullmq';
+import { Queue, Worker } from '@vonsteer/kiq/bullmq';

-const queue = new Queue('emails', { connection });
+const queue = new Queue('emails', { kiq });
```

| From             | To                            | Guide                                                  |
| ---------------- | ----------------------------- | ------------------------------------------------------ |
| `bull`           | `@vonsteer/kiq/bull`          | [Migrating from Bull](docs/migrating-from-bull.md)     |
| `bullmq`         | `@vonsteer/kiq/bullmq`        | [Migrating from BullMQ](docs/migrating-from-bullmq.md) |
| `@nestjs/bull`   | `@vonsteer/kiq/nestjs/bull`   | [Migrating from Bull](docs/migrating-from-bull.md)     |
| `@nestjs/bullmq` | `@vonsteer/kiq/nestjs/bullmq` | [Migrating from BullMQ](docs/migrating-from-bullmq.md) |

CI runs the same scenarios on Bull, BullMQ and kiq. A feature that kiq doesn't have throws `KiqUnsupportedError`, and [Compatibility](docs/compatibility.md) lists them all.

## Compared with others

|                                    | kiq                          | BullMQ          | pg-boss                |
| ---------------------------------- | ---------------------------- | --------------- | ---------------------- |
| Storage                            | Postgres, Redis, Valkey, SQS | Redis           | Postgres               |
| Payload types                      | Inferred from the handler    | Written by hand | Written by hand        |
| New jobs reach an idle worker      | At once                      | At once         | By polling or `NOTIFY` |
| Send inside a database transaction | On Postgres                  | No              | Yes                    |
| Flows, dashboard                   | No                           | Yes             | Yes                    |

If you need flows or a dashboard, use BullMQ on Redis or pg-boss on Postgres.

## More

- [Example](examples/webhook-delivery): a NestJS webhook sender
- [Release notes](https://github.com/vonsteer/kiq/releases)

## Contributing

Bug reports, fixes and ideas are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) shows how to set up the project, run the tests and open a pull request.

## License

[MIT](LICENSE)

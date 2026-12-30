# kiq

[![npm](https://img.shields.io/npm/v/%40vonsteer%2Fkiq)](https://www.npmjs.com/package/@vonsteer/kiq)
[![CI](https://github.com/vonsteer/kiq/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/vonsteer/kiq/actions/workflows/ci.yml?query=branch%3Amain)
[![coverage](https://img.shields.io/badge/coverage-100%25-brightgreen)](vitest.config.ts)
[![node](https://img.shields.io/node/v/%40vonsteer%2Fkiq)](package.json)
[![license](https://img.shields.io/npm/l/%40vonsteer%2Fkiq)](LICENSE)

A typed job queue for Node.js that runs on Postgres, Redis, Valkey or SQS.

```ts
const sendEmail = kiq.task('send-email', async ({ to }: { to: string }) => {
  await mailer.send(to);
});

await sendEmail.kiq({ to: 'ada@example.com' });
```

- `sendEmail.kiq()` only accepts what the handler takes, and results have the type it returns.
- You pass in your own `pg`, `ioredis`, `iovalkey` or AWS client, so kiq never reads credentials.
- If you use Bull or BullMQ, you can [change the imports](#replace-bull-or-bullmq) and keep your processors. This works for the NestJS modules too.
- It has retries with backoff, delays, priorities, cron schedules, rate limits, time limits and graceful shutdown.

## Quick start

```sh
npm install @vonsteer/kiq pg
```

```ts
import { createKiq } from '@vonsteer/kiq';
import { migrations, postgresBackend } from '@vonsteer/kiq/postgres';
import pg from 'pg';

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
for (const sql of migrations()) await pool.query(sql); // once, in your migration tool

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

## Backends

| Backend                       | Setup                                                                 | New jobs reach an idle worker |
| ----------------------------- | --------------------------------------------------------------------- | ----------------------------- |
| Postgres                      | `postgresBackend({ pool })` from `@vonsteer/kiq/postgres`             | At once, through `NOTIFY`     |
| Redis, single or cluster      | `redisBackend({ client })` from `@vonsteer/kiq/redis`                 | At once, through pub/sub      |
| Valkey, single or cluster     | `valkeyBackend({ client })` from `@vonsteer/kiq/valkey`               | At once, through pub/sub      |
| SQS, with or without DynamoDB | `sqsBackend({ client, jobsUrl, delaysUrl })` from `@vonsteer/kiq/sqs` | At once, through long polling |
| Memory, for tests             | `memoryBackend()` from `@vonsteer/kiq`                                | At once                       |

kiq doesn't create tables or SQS queues, so you can use Terraform or your own migrations. [Backends](docs/backends.md) has the setup, limits and IAM permissions of each one.

## Usage

### Delay, dedupe and cancel

```ts
const handle = await sendEmail.kiq({ to }, { delay: 60_000, jobId: 'welcome:42' });
await handle.cancel();
```

A second send with the same `jobId` does nothing for as long as the job is kept: 1 day after it completes and 7 days after it fails, unless you set `keepCompletedMs` or `keepFailedMs`.

### Send inside a transaction

On Postgres, a job can commit together with your own data:

```ts
const backend = postgresBackend({ pool });

await client.query('BEGIN');
await client.query('INSERT INTO orders (id) VALUES ($1)', [id]);
await backend.inTransaction(client, () => billOrder.kiq({ id }));
await client.query('COMMIT');
```

If the transaction rolls back, the job never existed. [Backends](docs/backends.md#transactions) says what else runs in it.

### Schedules

```ts
kiq.schedule(report, undefined, { name: 'daily-report', cron: '0 8 * * *', tz: 'America/Mexico_City' });
```

You can add the same schedule in every worker process. kiq creates one job per slot.

### Rate limits

```ts
kiq.queue('partner-api', { rateLimit: { max: 4, durationMs: 15_000 } });
```

All workers of the queue share the limit.

### Time limits

```ts
const callPartner = kiq.task(
  'call-partner',
  { queue: 'partner-api', timeoutMs: 30_000 },
  async (url: string, ctx) => {
    await fetch(url, { signal: ctx.signal });
  },
);
```

JavaScript can't kill a running promise. At `timeoutMs`, kiq aborts `ctx.signal`, counts the attempt as failed and moves on. A handler that ignores the signal keeps running, possibly next to its own retry.

### Pause

```ts
await kiq.pause({ queue: 'partner-api' });
await kiq.resume({ queue: 'partner-api' });
```

Workers in every process stop taking jobs of the queue within 5 seconds, and running jobs go on. `worker.pause()` and `worker.resume()` do the same for one worker, and `await worker.pause()` waits for its running jobs.

### Fail without retries

Throw `UnrecoverableError` to fail a job at once.

Call `ctx.discard()` to let the current attempt finish, but without a retry if it fails.

### Run failed jobs again

```ts
for (const job of await kiq.jobs({ queue: 'emails', state: 'failed' })) {
  await kiq.handle(job).runNow();
}
```

A failed job starts over with all its attempts. `runNow()` also starts a delayed job early. It returns `false` if the job is running, completed or gone.

### Progress

```ts
const importRows = kiq.task('import-rows', async ({ file }: { file: string }, ctx) => {
  for (const page of pages(file, { after: Number(ctx.job.progress ?? 0) })) {
    await save(page);
    await ctx.updateProgress(page.number);
  }
});
```

Progress is saved with the job, so a retry can continue where the last attempt stopped. Workers emit `progress`, and `kiq.get()` shows the last value. `ctx.updateData(data)` changes the data for the next attempt.

### Big payloads

```ts
const kiq = createKiq({ backend, payloadStore: s3Payloads({ client, bucket }) });
```

Payloads and results over 200 kB go to S3. `s3Payloads` comes from `@vonsteer/kiq/s3`.

### Idle workers

A new job wakes an idle worker at once. Workers also look for jobs after 1 s, and then up to every 5 s, in case a wake-up gets lost. `idleWait: { minMs, maxMs }` in `createKiq` sets how often.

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

## More docs

- [Tracing](docs/tracing.md) with OpenTelemetry
- [Example](examples/webhook-delivery): a NestJS webhook sender
- [Release notes](https://github.com/vonsteer/kiq/releases)

## Contributing

Bug reports, fixes and ideas are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) shows how to set up the project, run the tests and open a pull request.

## License

[MIT](LICENSE)

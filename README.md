# kiq

Typed job queue for TypeScript. It stores jobs in Postgres, Redis, DynamoDB, or SQS with DynamoDB, and it can stand in for Bull and BullMQ.

> **A job can run more than once.** If a worker dies, or loses its lease, another worker runs the job again. Handlers must be idempotent: running one twice must do no harm. Bull and BullMQ have the same rule.

## Quick start

```sh
npm install @vonsteer/kiq pg
```

```ts
import { createKiq } from '@vonsteer/kiq';
import { postgresBackend } from '@vonsteer/kiq/postgres';
import pg from 'pg';

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const kiq = createKiq({ backend: postgresBackend({ pool }) });

const sendEmail = kiq.task(
  'send-email',
  { queue: 'emails', attempts: 5, backoff: { type: 'exponential', delay: 1_000 }, timeoutMs: 30_000 },
  async ({ to }: { to: string }, ctx) => mailer.send(to, { signal: ctx.signal }),
);

const worker = kiq.worker({ queues: ['emails'], concurrency: 10 });
worker.on('failed', (job, error) => console.error(job.id, error));
await worker.start();

const handle = await sendEmail.kiq({ to: 'ada@example.com' });
await handle.result({ timeout: 30_000 });

await worker.close();
```

`sendEmail.kiq()` accepts only the type its handler takes, and `handle.result()` returns the type the handler returns.

kiq uses the clients you give it. It never reads credentials and never creates tables or queues. Create the Postgres tables first, with the SQL that `migrations()` returns. [Backends](docs/backends.md) has the setup for each one.

| Backend                  | Setup                                                                   |
| ------------------------ | ----------------------------------------------------------------------- |
| Postgres                 | `postgresBackend({ pool })` from `@vonsteer/kiq/postgres`               |
| Redis, single or cluster | `redisBackend({ client })` from `@vonsteer/kiq/redis`                   |
| DynamoDB                 | `dynamoBackend({ client, table })` from `@vonsteer/kiq/dynamodb`        |
| SQS + DynamoDB           | `sqsBackend({ sqs, dynamo, table, queueUrl })` from `@vonsteer/kiq/sqs` |
| Memory, for tests        | `memoryBackend()` from `@vonsteer/kiq`                                  |

## More

```ts
await sendEmail.kiq({ to }, { delay: 60_000, jobId: 'welcome:42' });
await handle.cancel();

kiq.schedule(report, undefined, { name: 'daily-report', cron: '0 8 * * *', tz: 'America/Mexico_City' });
kiq.queue('partner-api', { rateLimit: { max: 4, durationMs: 15_000 } });
```

- **`jobId`** makes a send idempotent for as long as the job is kept: 1 day after it completes and 7 days after it fails, unless you set `keepCompletedMs` or `keepFailedMs`.
- **Schedules** run in every worker process and need no leader. The slot is part of the job id, so each slot becomes one job.
- **`UnrecoverableError`** fails a job at once, without more attempts.
- **Big payloads** can go to S3 with `payloadStore: s3Payloads({ client, bucket })` from `@vonsteer/kiq/s3`.

- **Idle workers poll**, after 1 s and then up to every 5 s. Set `idleWait: { minMs, maxMs }` in `createKiq` if jobs on quiet queues must start sooner.

### A timeout can't stop your code

JavaScript can't kill a running promise. At `timeoutMs`, kiq aborts `ctx.signal`, counts the attempt as failed and moves on. A handler that ignores the signal keeps running, possibly next to its own retry. Pass `ctx.signal` to `fetch` and to your clients.

## Compared with others

|                                 | kiq                            | BullMQ          | taskiq                |
| ------------------------------- | ------------------------------ | --------------- | --------------------- |
| Language                        | TypeScript                     | TypeScript      | Python                |
| Storage                         | Postgres, Redis, DynamoDB, SQS | Redis           | Many, through plugins |
| Payload types from the handler  | Yes                            | Written by hand | Yes                   |
| Flows, dashboards, job progress | No                             | Yes             | Partly                |

## Docs

- [Backends](docs/backends.md): setup, limits and IAM permissions
- [Compatibility](docs/compatibility.md) with Bull and BullMQ, and what differs
- [Migrating from Bull](docs/migrating-from-bull.md)
- [Migrating from BullMQ](docs/migrating-from-bullmq.md)
- [Tracing](docs/tracing.md) with OpenTelemetry
- [Example](examples/webhook-delivery): a NestJS webhook sender

## License

MIT

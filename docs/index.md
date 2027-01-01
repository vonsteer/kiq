<img src="icons/logo-light.svg#only-light" alt="kiq" width="180"><img src="icons/logo-dark.svg#only-dark" alt="kiq" width="180">

# A typed job queue for Node.js

kiq runs on Postgres, Redis, Valkey or SQS.

**Run 10 million jobs a month for $15 on SQS, or for nothing extra on a Postgres you already run, if it has room.** Two large Redis nodes cost $231 a month, busy or idle. [See what each backend costs](why.md#what-each-backend-costs).

```ts
const sendEmail = kiq.task('send-email', async ({ to }: { to: string }) => {
  await mailer.send(to);
});

await sendEmail.kiq({ to: 'ada@example.com' });
```

## Features

- **Typed.** `sendEmail.kiq()` only accepts what the handler takes, and results have the type it returns.
- **Runs on what you have.** Change the backend and keep your tasks. You pass in your own client, so kiq never reads credentials.
- **Drop-in for Bull and BullMQ.** Change the imports and keep your processors, also with NestJS.
- **Complete.** Retries with backoff, delays, priorities, cron schedules, rate limits, time limits, progress, pause and graceful shutdown.
- **Transactions.** On Postgres, a job can commit together with your own data.

## Where to go

- Is it for you? Read [Why kiq](why.md), with the cost and speed of each backend.
- New to kiq? Start with [Getting started](getting-started.md).
- Using Bull or BullMQ? Read [Migrating from Bull](migrating-from-bull.md) or [Migrating from BullMQ](migrating-from-bullmq.md).
- Not sure where to keep your jobs? Compare the [backends](backends.md).

## Compared with others

|                                    | kiq                          | BullMQ          | pg-boss                |
| ---------------------------------- | ---------------------------- | --------------- | ---------------------- |
| Storage                            | Postgres, Redis, Valkey, SQS | Redis           | Postgres               |
| Payload types                      | Inferred from the handler    | Written by hand | Written by hand        |
| New jobs reach an idle worker      | At once                      | At once         | By polling or `NOTIFY` |
| Send inside a database transaction | On Postgres                  | No              | Yes                    |
| Flows, dashboard                   | No                           | Yes             | Yes                    |

If you need flows or a dashboard, use BullMQ on Redis or pg-boss on Postgres.

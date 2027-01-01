# Migrating from BullMQ

Move one queue at a time, with both libraries running side by side.

## 1. Check what you use

kiq throws `KiqUnsupportedError` when it meets a feature it doesn't have. Search your code for them before you start:

```sh
rg -n "QueueEvents|waitUntilFinished|ParentOnFailure|DependencyOnFailure|\.log\(|lifo|keepLastIfActive|DeduplicationJobId|DeduplicationKey" src
```

`QueueEvents` works if you pass `events: true` to `createKiq`, but [without the result of the job](compatibility.md#against-both). In place of `job.waitUntilFinished()`, use `kiq.handle({ queue, id }).result()`.

`FlowProducer` works, but [a parent fails when one of its children fails](compatibility.md#against-bullmq).

Files as processors don't work either. Pass a function. [Compatibility](compatibility.md) lists every feature.

## 2. Pick a backend

| You have                            | Use                      |
| ----------------------------------- | ------------------------ |
| Postgres already, and modest volume | `@vonsteer/kiq/postgres` |
| AWS, and no wish to run servers     | `@vonsteer/kiq/sqs`      |
| Redis you're happy with             | `@vonsteer/kiq/redis`    |
| Valkey, or a wish to leave Redis    | `@vonsteer/kiq/valkey`   |

## 3. Make sure handlers are idempotent

A job can run twice, as before. Check the handlers that send money, emails or webhooks.

## 4. Swap the imports

| Before           | After                         |
| ---------------- | ----------------------------- |
| `bullmq`         | `@vonsteer/kiq/bullmq`        |
| `@nestjs/bullmq` | `@vonsteer/kiq/nestjs/bullmq` |

Pass `kiq` where the `connection` was, to queues and to workers:

```ts
import { createKiq } from '@vonsteer/kiq';
import { Queue, Worker } from '@vonsteer/kiq/bullmq';

const kiq = createKiq({ backend });
const emails = new Queue('emails', { kiq });
const worker = new Worker('emails', async (job) => send(job.data), { kiq, concurrency: 10 });
```

With NestJS:

```ts
import { BullModule } from '@vonsteer/kiq/nestjs/bullmq';

BullModule.forRoot({ kiq });
BullModule.registerQueue({ name: 'emails' });
```

`forRootAsync` and `registerQueueAsync` take `useFactory`, `inject` and `imports`, not `useClass` or `useExisting`.

`getQueueToken` returns a different token than the one of `@nestjs/bullmq`, so import it from kiq too, also in tests.

## 5. Run both, one queue at a time

1. Start kiq workers for the queue next to the old ones.
2. Behind a flag per queue, switch producers to kiq.
3. Keep the old workers until `waiting`, `delayed` and `active` of the old queue are all 0. Check the longest delay first, because it can be days away.
4. Remove the old repeat job before its kiq schedule starts, or it runs twice.

## 6. Watch it

Follow failed jobs, retries, and the time from add to start, per queue. [Tracing](tracing.md) links producers and workers.

## 7. Roll back with the flag

Send new jobs to the old library again, and keep the kiq workers until the kiq queue is empty.

## 8. Clean up

Remove the old library, and Redis if nothing else uses it, once every queue has moved and is empty.

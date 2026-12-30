# Workers

```ts
const worker = kiq.worker({ queues: ['emails', 'images'], concurrency: 10 });
await worker.start();
```

| Option            | Default                     | What it does                                            |
| ----------------- | --------------------------- | ------------------------------------------------------- |
| `concurrency`     | Required                    | How many jobs run at once, for each queue               |
| `queues`          | Every queue that has a task | Which queues to work on                                 |
| `leaseMs`         | 30,000                      | How long a job stays taken if this process dies         |
| `maxStalledCount` | None                        | See [When a worker dies](retries.md#when-a-worker-dies) |
| `backoffDelay`    | `fixed` and `exponential`   | See [Your own backoff](retries.md#your-own-backoff)     |

You can run as many worker processes as you like. Each job goes to one of them.

## Events

```ts
worker.on('completed', (job, result) => {});
worker.on('retrying', (job, error) => {}); // an attempt failed and another one follows
worker.on('failed', (job, error) => {}); // the last attempt failed
worker.on('error', (error) => {}); // the backend can't be reached, for example
```

There are also `active`, `stalled` and `progress`. A worker only emits events for its own jobs. To hear about the jobs of every process, use [`kiq.events()`](events.md).

## Shut down

```ts
process.once('SIGTERM', () => worker.close());
```

`close()` stops taking jobs and waits up to 30 seconds for the running ones. It then aborts their `ctx.signal` and gives them back, so another worker can run them at once. Pass another limit in ms with `close(10_000)`, and keep it below the time your platform waits before it kills the process. On SQS, `close()` can take up to 10 seconds even with a shorter limit.

kiq doesn't close the clients you passed in. Close them after the worker.

## Rate limits

```ts
kiq.queue('partner-api', { rateLimit: { max: 4, durationMs: 15_000 } });
```

All workers of the queue share the limit. Set it in every process that runs one.

## Pause

```ts
await kiq.pause({ queue: 'partner-api' });
await kiq.resume({ queue: 'partner-api' });
```

Workers in every process stop taking jobs of the queue within 5 seconds, and running jobs go on. `worker.pause()` and `worker.resume()` do the same for one worker, and `await worker.pause()` waits for its running jobs.

## Idle workers

A new job wakes an idle worker at once. Workers also look for jobs after 1 s, and then up to every 5 s, in case a wake-up gets lost. `idleWait: { minMs, maxMs }` in `createKiq` sets how often.

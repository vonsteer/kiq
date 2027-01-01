# Retries and failures

A job runs once, unless you give it more `attempts`.

## Backoff

```ts
const callPartner = kiq.task(
  'call-partner',
  { attempts: 5, backoff: { type: 'exponential', delay: 1_000, jitter: 0.5 } },
  async (url: string) => {
    await fetch(url);
  },
);
```

- `fixed` waits `delay` ms before each retry.
- `exponential` waits 1, 2, 4, 8, ... times `delay`.
- `jitter` takes a random share off each wait, here up to half. Jobs that failed together then don't retry together.

## Your own backoff

Give the worker a `backoffDelay` function to decide the wait yourself. This one follows the `Retry-After` header of a partner:

```ts
class RateLimited extends Error {
  constructor(readonly retryAfterMs: number) {
    super('rate limited');
  }
}

const worker = kiq.worker({
  concurrency: 10,
  backoffDelay: ({ attempt, error, job }) => {
    if (error instanceof RateLimited) return error.retryAfterMs;
    if (job.name === 'send-code' && attempt === 2) return -1;
    return 1_000 * attempt;
  },
});
```

- It returns milliseconds, or a promise of them. `-1` fails the job without another attempt.
- It runs for every failed attempt that has another one left, and replaces `fixed` and `exponential`. `jitter` still applies.
- If it throws, the job fails.

To pick a rule per job, send `backoff: { type: 'custom', name: 'slow-partner' }` and read `backoff.name` in the function. Deploy the workers before you send such jobs: kiq 0.3 and older can't read them.

## Time limits

```ts
const report = kiq.task('report', { timeoutMs: 30_000 }, async (url: string, ctx) => {
  await fetch(url, { signal: ctx.signal });
});
```

JavaScript can't kill a running promise. At `timeoutMs`, kiq aborts `ctx.signal`, counts the attempt as failed and moves on. A handler that ignores the signal keeps running, possibly next to its own retry.

`ctx.signal` also aborts when the worker shuts down, and when another worker took the job over.

## Fail without retries

Throw `UnrecoverableError` to fail a job at once:

```ts
import { UnrecoverableError } from '@vonsteer/kiq';

throw new UnrecoverableError('the account is closed');
```

Call `ctx.discard()` to let the current attempt finish, but without a retry if it fails.

## Run failed jobs again

```ts
for (const job of await kiq.jobs({ queue: 'emails', state: 'failed' })) {
  await kiq.handle(job).runNow();
}
```

A failed job starts over with all its attempts. `runNow()` also starts a delayed job early. It returns `false` if the job is running, completed or gone.

Failed jobs are kept for 7 days. Set `keepFailedMs` to change that.

## When a worker dies

A worker holds a lease on each job it runs, and renews it while the job runs. If the process dies, the lease ends after `leaseMs`, 30 seconds by default, and another worker takes the job and emits `stalled`.

The lost run counts as an attempt. With attempts left, the job runs again. With the default of 1 attempt, it fails.

To count lost runs apart from failures, set `maxStalledCount` on the worker. With `maxStalledCount: 1`, a job may lose its worker once and still has all its attempts. On SQS this needs `tracking`: without it, [a lost run always uses an attempt](backends.md#how-retries-work).

# Tasks and jobs

A task is a handler with a name. Each time you send it, you create a job.

## Write a task

```ts
const resize = kiq.task(
  'resize',
  { queue: 'images', attempts: 3 },
  async ({ url, width }: { url: string; width: number }, ctx) => {
    ctx.log.info(`attempt ${ctx.attempt}`);
    return { bytes: await resizeImage(url, width) };
  },
);
```

The options are the defaults for every job of the task. Without `queue`, jobs go to the queue `default`. Data and results have to survive `JSON.stringify`.

## Send a job

```ts
const handle = await resize.kiq({ url, width: 200 }, { delay: 60_000 });
```

| Option               | Default  | What it does                                                          |
| -------------------- | -------- | --------------------------------------------------------------------- |
| `delay`              | 0        | Waits this many ms before the first attempt                           |
| `jobId`              | Random   | Does nothing if a job with this id is still kept                      |
| `deduplication`      | None     | `{ id, ttlMs }`, for [one job at a time](#send-a-job-only-once)       |
| `priority`           | 0        | A lower number runs first                                             |
| `attempts`           | 1        | How often the job may run, the first time included                    |
| `backoff`            | None     | How long to wait [between attempts](retries.md)                       |
| `timeoutMs`          | None     | The [time limit](retries.md#time-limits) of an attempt                |
| `keepCompletedMs`    | 1 day    | How long to keep the job after it completes                           |
| `keepFailedMs`       | 7 days   | How long to keep the job after it fails                               |
| `keepCompletedCount` | No limit | How many completed jobs of the queue to [keep](#keep-the-newest-jobs) |
| `keepFailedCount`    | No limit | How many failed jobs of the queue to keep                             |

A process that doesn't have the task can send by name:

```ts
await kiq.add({ queue: 'images', name: 'resize', data: { url, width: 200 } });
```

### Keep the newest jobs

```ts
await resize.kiq({ url, width: 200 }, { keepCompletedCount: 100, keepFailedCount: 1_000 });
```

When this job completes, only the 100 newest completed jobs of its queue stay, this one included. Older ones are deleted at once. 0 deletes the job itself.

- The time limits still apply, so a job can go before the count is reached.
- Use the same count for every job of a queue. Each job applies its own count when it finishes.
- When many jobs finish at the same moment, a few more can stay until the next one finishes. One job deletes at most 1,000 others.
- On SQS this is [off by default, because it costs extra](backends.md#keep-the-newest-jobs), and `add` throws `KiqUnsupportedError`.

## Send a job only once

```ts
await sendEmail.kiq({ to }, { jobId: 'welcome:42' });
```

A second send with the same `jobId` does nothing for as long as the first job is kept.

To send a job again after it finishes, but never two at the same time, use `deduplication`:

```ts
const refresh = kiq.task('refresh', { deduplication: { id: 'refresh' } }, refreshReports);

const first = await refresh.kiq({ full: true });
const second = await refresh.kiq({ full: true }); // same id as `first`, nothing is added
```

The id belongs to the queue. While a job holds it, a send with the same id adds nothing and returns the handle of that job. Without `ttlMs`, the job holds the id until it completes, fails or is removed.

With `ttlMs`, the job holds the id for that time after you send it, also when it finishes sooner. After that time the id is free, even if the job still runs:

```ts
await alertTeam.kiq({ host }, { deduplication: { id: `down:${host}`, ttlMs: 60_000 } });
```

- `handle.cancel()` frees the id at once.
- A failed job that you run again takes its id back, unless another job holds it by then. In that case both run.
- In an open [Postgres transaction](#send-inside-a-transaction), other sends with the same id wait until you commit or roll back.
- On SQS this needs [tracking](backends.md#choose-what-to-track).

## Follow a job

`kiq()` returns a handle. To get one later, use `kiq.handle({ queue, id })`.

```ts
await handle.state(); // 'waiting', 'delayed', 'active', 'completed', 'failed' or null
await handle.result({ timeout: 10_000 }); // waits, and throws if the job failed
await handle.cancel(); // removes a job that hasn't started
await handle.runNow(); // runs a delayed job now, or a failed one again
```

```mermaid
stateDiagram-v2
  [*] --> waiting
  [*] --> delayed: with a delay
  delayed --> waiting
  waiting --> active
  active --> completed
  active --> delayed: failed, attempts left
  active --> failed: no attempts left
  failed --> waiting: runNow
```

To look at many jobs, use `kiq.jobs` and `kiq.counts`:

```ts
await kiq.counts({ queue: 'images' }); // { waiting: 3, delayed: 0, active: 1, ... }
await kiq.jobs({ queue: 'images', state: 'failed', limit: 20 });
```

## Save progress

```ts
const importRows = kiq.task('import-rows', async ({ file }: { file: string }, ctx) => {
  for (const page of pages(file, { after: Number(ctx.job.progress ?? 0) })) {
    await save(page);
    await ctx.updateProgress(page.number);
  }
});
```

Progress is saved with the job, so a retry can continue where the last attempt stopped. Workers emit `progress`, and `kiq.get()` shows the last value. `ctx.updateData(data)` changes the data for the next attempt.

## Send inside a transaction

On Postgres, a job can commit together with your own data:

```ts
await client.query('BEGIN');
await client.query('INSERT INTO orders (id) VALUES ($1)', [id]);
await backend.inTransaction(client, () => billOrder.kiq({ id }));
await client.query('COMMIT');
```

If the transaction rolls back, the job never existed. [Backends](backends.md#transactions) says what else runs in it.

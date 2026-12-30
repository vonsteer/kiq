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

| Option            | Default | What it does                                           |
| ----------------- | ------- | ------------------------------------------------------ |
| `delay`           | 0       | Waits this many ms before the first attempt            |
| `jobId`           | Random  | Does nothing if a job with this id is still kept       |
| `priority`        | 0       | A lower number runs first                              |
| `attempts`        | 1       | How often the job may run, the first time included     |
| `backoff`         | None    | How long to wait [between attempts](retries.md)        |
| `timeoutMs`       | None    | The [time limit](retries.md#time-limits) of an attempt |
| `keepCompletedMs` | 1 day   | How long to keep the job after it completes            |
| `keepFailedMs`    | 7 days  | How long to keep the job after it fails                |

A process that doesn't have the task can send by name:

```ts
await kiq.add({ queue: 'images', name: 'resize', data: { url, width: 200 } });
```

## Send a job only once

```ts
await sendEmail.kiq({ to }, { jobId: 'welcome:42' });
```

A second send with the same `jobId` does nothing for as long as the first job is kept.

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

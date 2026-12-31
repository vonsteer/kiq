# Flows

A flow is a job with children. It runs once all its children completed, and can read what they returned:

```ts
const renderPage = kiq.task('render-page', { queue: 'pages' }, async (page: number) => render(page));

const publish = kiq.task('publish', { queue: 'reports' }, async (report: { title: string }, ctx) => {
  const pages = await ctx.childResults();
  await save(
    report.title,
    pages.map(({ result }) => result),
  );
});

const handle = await kiq.flow({
  task: publish,
  data: { title: 'May' },
  children: [
    { task: renderPage, data: 1 },
    { task: renderPage, data: 2, opts: { attempts: 5 } },
  ],
});
```

- `handle` is the [handle](tasks.md#follow-a-job) of `publish`. `handle.children` has the handles of the children that this call added.
- Children can have children of their own, and each job can be in a different queue. For a task of another process, pass `task: { queue, name }`.
- `ctx.childResults()` returns `{ queue, id, name, result }` for each child, in the order you gave them. Outside of the handler, use `kiq.childResults({ queue, id })`.
- While a job waits for its children, its state is `delayed` and `handle.runNow()` returns `false`.

## When a child fails

| What happens                                 | Result                                                                                  |
| -------------------------------------------- | --------------------------------------------------------------------------------------- |
| A child fails its last attempt               | Every job above it fails, with the id and the error of the child in its own error       |
| You cancel a child before it runs            | Every job above it fails                                                                |
| You run the failed child again, and it works | The jobs above it run too, once they wait for no other child                            |
| You cancel a job that waits for children     | Its children still run, and every job above it fails                                    |
| The worker of a child dies                   | The child [runs again](retries.md#when-a-worker-dies). The first result it saved counts |

The other children keep running when one of them fails. To run the flow again, call `runNow()` on the child that failed. On a job that failed because of a child, `runNow()` returns `false`.

## If the process dies while it sends a flow

kiq adds a job before its children, so a child never finishes before its parent exists. If the process dies in between, some children are missing and the job above them waits until you cancel it. There are two ways to prevent this:

- Give every job a `jobId`, and call `kiq.flow` again with the same jobs. It adds only the ones that are missing.
- On Postgres, send the flow [in a transaction](backends.md#transactions). Then all of its jobs are added, or none.

A `jobId` in a flow can't belong to a job outside of it. `kiq.flow` then throws, and the jobs above it fail.

## Limits

- Workers need version 0.4.2 or later. Update all of them before you send the first flow, because an older worker finishes a child without telling its parent, which then waits until you cancel it.
- A job with children can't have a `delay`, and no job of a flow can have `deduplication`. Both throw `KiqUnsupportedError`.
- The results are kept with the parent, and deleted with it. On SQS they are deleted when the parent completes.
- On SQS, the data of a parent and the results of its children share one DynamoDB row, and must fit in 350,000 bytes together. The list of children takes about 200 bytes for each child. A child whose result doesn't fit fails. For big results, use a [`payloadStore`](big-payloads.md) with a low `thresholdBytes`, such as `1_000`.
- On SQS, a job with children needs a queue [with tracking](backends.md#choose-what-to-track). The children don't.
- Each child makes two more requests to the backend when it finishes.

# Events

The [events of a worker](workers.md#events) are only for its own jobs. With `events: true`, workers also send them to other processes, for example to a web server that shows what happens to a job:

```ts
const kiq = createKiq({ backend, events: true });

const events = kiq.events({ queue: 'emails' });
events.on('completed', ({ id, name }) => {});
events.on('failed', ({ id, name, error }) => {});
await events.ready();
```

Set `events: true` in every process that runs workers and in every process that listens. `ready()` resolves when events start to come in. Call `await events.close()` when you no longer need them.

| Event       | When                                                                    |
| ----------- | ----------------------------------------------------------------------- |
| `active`    | A worker starts an attempt                                              |
| `progress`  | The handler [saves progress](tasks.md#save-progress)                    |
| `retrying`  | An attempt failed and another one follows                               |
| `completed` | The job completed                                                       |
| `failed`    | The last attempt failed                                                 |
| `stalled`   | A worker finds a job whose [worker died](retries.md#when-a-worker-dies) |
| `error`     | kiq can't listen, or can't read an event. It tries again after 1 s      |

Each event has the `id`, `queue` and `name` of the job. `retrying` and `failed` also have `error`, the first 1,000 characters of the message. If your error messages contain personal data, every process that listens gets it.

Events never have the data, the progress or the result of a job. Read those with `kiq.get({ queue, id })`.

If nothing listens to `error`, kiq writes the errors to the `logger`.

## Events can get lost

kiq doesn't store events. You miss what happens before `ready()` and while the connection is down. Use events to update a page or a counter. If your code has to know how a job ended, use [`handle.result()`](tasks.md#follow-a-job) or `kiq.get`.

Sending an event never holds up its job. If it can't be sent, kiq logs the error and the job goes on. `worker.close()` waits up to 1 second for the last events.

## On each backend

- **Postgres** sends events with `NOTIFY`, and listens on the connection that wakes the workers. `NOTIFY` takes a short lock on the whole database, so a process sends the events that are waiting in one query. It doesn't work behind PgBouncer in transaction mode, and `createKiq` throws if the pool has `max: 1`.
- **Redis and Valkey** use pub/sub, on the connection that wakes the workers.
- **SQS** needs an SNS topic, more permissions, and [costs extra for each event](backends.md#events-from-every-process). Without the topic, `createKiq` throws `KiqUnsupportedError`. The events of the worker are free there.
- **Memory** has events within the process.

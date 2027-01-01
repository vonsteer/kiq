# Dashboard

A web page that shows your queues and their jobs. You can also let it pause queues, and retry, run or cancel jobs. It is part of `@vonsteer/kiq`, so there is nothing else to install.

![The dashboard with four queues, and the failed jobs of one of them](images/dashboard.png)

`createDashboard` returns a request listener for Express, NestJS or `node:http`. The page updates every 5 seconds.

## Express

```ts
import { createDashboard } from '@vonsteer/kiq/dashboard';
import type { Request } from 'express';

app.use(
  '/admin/queues',
  createDashboard({
    kiq,
    queues: ['emails', 'reports'],
    authorize: (req: Request) => req.session.user?.role === 'admin',
    allowActions: true,
  }),
);
```

Add your session middleware before the dashboard, so `authorize` can read the session.

## NestJS

This example has no sessions. The browser asks for a user name and a password, and the password comes from an environment variable. It uses the default Express adapter of NestJS.

```ts
import { createHash, timingSafeEqual } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { NestFactory } from '@nestjs/core';
import { createDashboard } from '@vonsteer/kiq/dashboard';

const password = process.env.DASHBOARD_PASSWORD;
if (!password) throw new Error('Set DASHBOARD_PASSWORD');

const digest = (text: string) => createHash('sha256').update(text).digest();
const expected = digest(`Basic ${Buffer.from(`admin:${password}`).toString('base64')}`);

const dashboard = createDashboard({
  kiq,
  queues: ['emails', 'reports'],
  authorize: ({ headers }) => timingSafeEqual(digest(headers.authorization ?? ''), expected),
});

const app = await NestFactory.create(AppModule);
app.use('/admin/queues', (_req: IncomingMessage, res: ServerResponse, next: () => void) => {
  res.setHeader('WWW-Authenticate', 'Basic realm="queues"');
  next();
});
app.use('/admin/queues', dashboard);
await app.listen(3000);
```

Use a long random password, keep it out of Git, and serve the page over HTTPS only.

## `node:http`

Without a router, set `basePath` to the path of the dashboard:

```ts
import { createServer } from 'node:http';

createServer(createDashboard({ kiq, queues, authorize, basePath: '/admin/queues' })).listen(3000);
```

## Options

| Option         | Default   | What it does                                                             |
| -------------- | --------- | ------------------------------------------------------------------------ |
| `kiq`          | Required  | The `Kiq` to read from                                                   |
| `queues`       | Required  | The queues to show. Requests for other queues are refused                |
| `authorize`    | Required  | Gets every request and returns whether to allow it. Can return a promise |
| `allowActions` | `false`   | Lets users pause and resume queues, and retry, run now and cancel jobs   |
| `showData`     | `false`   | Shows the payload, progress, result and meta of a job                    |
| `basePath`     | None      | The public path of the dashboard, for servers without a router           |
| `logger`       | `console` | Gets the errors. The browser only sees that something went wrong         |

## Security

- `authorize` runs before everything else. If it returns anything but `true`, or throws, the answer is 401.
- Everyone that `authorize` lets in can use the actions. To give some people a page without actions, mount a second dashboard on another path.
- Payloads often hold personal data, so the server leaves them out unless you set `showData`.
- Error messages, job names and job ids are always shown. Don't put personal data or credentials in them.
- Actions only work from the page itself, so another website can't start them. If your proxy changes the `Host` header, use HTTPS, or the actions are refused.

## Cost on SQS

!!! warning "An open dashboard can cost more than your jobs"

    With SQS and DynamoDB, a visible page reads **every row that your queues keep**, payloads included, every 5 seconds. DynamoDB charges for each of these reads.

This is the cost in `us-east-1` for each hour that one person has the page open:

| Kept jobs in all queues on the page | Cost an hour, jobs of 1 KB | Cost an hour, jobs of 10 KB |
| ----------------------------------- | -------------------------- | --------------------------- |
| 1,000                               | $0.02                      | $0.23                       |
| 10,000                              | $0.23                      | $2.25                       |
| 100,000                             | $2.25                      | $22.50                      |

Opening a queue reads its rows a second time on each update, to list the jobs. These numbers are calculated from the DynamoDB price. A tab in the background doesn't read anything.

To pay less:

- Close the page when you don't need it, and don't leave it on a wall screen.
- Keep finished jobs for a shorter time with `keepCompletedMs`, or keep only the [newest ones](backends.md#keep-the-newest-jobs).
- Leave busy queues out of `queues`.
- To watch only the backlog, use the [free numbers of SQS in CloudWatch](why.md#monitoring-and-scaling).

On Postgres, Redis and Valkey there is no charge for each read.

## Limits

- The page shows the 100 oldest jobs in each state.
- SQS queues [without tracking](backends.md#choose-what-to-track) show "Not tracked", because kiq can't count their jobs.
- If your jobs use [big payloads](big-payloads.md), the `kiq` of the dashboard needs the same `payloadStore`.

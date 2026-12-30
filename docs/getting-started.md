# Getting started

You need Node.js 22.12 or newer.

## Install

Install kiq and the client of your backend:

=== "Postgres"

    ```sh
    npm install @vonsteer/kiq pg
    ```

=== "Redis"

    ```sh
    npm install @vonsteer/kiq ioredis
    ```

=== "Valkey"

    ```sh
    npm install @vonsteer/kiq iovalkey
    ```

=== "SQS"

    ```sh
    npm install @vonsteer/kiq @aws-sdk/client-sqs
    ```

## Connect

=== "Postgres"

    ```ts
    import { createKiq } from '@vonsteer/kiq';
    import { migrations, postgresBackend } from '@vonsteer/kiq/postgres';
    import pg from 'pg';

    const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
    for (const sql of migrations()) await pool.query(sql);

    export const kiq = createKiq({ backend: postgresBackend({ pool }) });
    ```

    Run the migrations once, for example in your migration tool.

=== "Redis"

    ```ts
    import { createKiq } from '@vonsteer/kiq';
    import { redisBackend } from '@vonsteer/kiq/redis';
    import { Redis } from 'ioredis';

    const client = new Redis(process.env.REDIS_URL ?? 'redis://localhost:6379');

    export const kiq = createKiq({ backend: redisBackend({ client }) });
    ```

=== "Valkey"

    ```ts
    import { createKiq } from '@vonsteer/kiq';
    import { valkeyBackend } from '@vonsteer/kiq/valkey';
    import { Redis } from 'iovalkey';

    const client = new Redis(process.env.VALKEY_URL ?? 'redis://localhost:6379');

    export const kiq = createKiq({ backend: valkeyBackend({ client }) });
    ```

=== "SQS"

    ```ts
    import { SQSClient } from '@aws-sdk/client-sqs';
    import { createKiq } from '@vonsteer/kiq';
    import { sqsBackend } from '@vonsteer/kiq/sqs';

    const url = 'https://sqs.us-east-1.amazonaws.com/111122223333';

    export const kiq = createKiq({
      backend: sqsBackend({
        client: new SQSClient(),
        jobsUrl: (queue) => `${url}/${queue}.fifo`,
        delaysUrl: `${url}/kiq-delays`,
      }),
    });
    ```

    You create the SQS queues yourself. [Backends](backends.md#create-the-queues-and-the-table) has the settings and a Terraform example.

To try kiq without any of these, use `memoryBackend()` from `@vonsteer/kiq`.

## Write a task

A task is a name and a handler:

```ts
export const greet = kiq.task('greet', async (name: string) => `Hello ${name}`);
```

## Start a worker

```ts
const worker = kiq.worker({ concurrency: 10 });
worker.on('failed', (job, error) => console.error(job.id, error));
await worker.start();

process.once('SIGTERM', () => worker.close());
```

A worker runs the tasks its process has imported. It can live in the process that sends jobs or in one of its own.

## Send a job

```ts
const handle = await greet.kiq('Ada');
console.log(await handle.result({ timeout: 10_000 })); // Hello Ada
```

!!! warning "A job can run more than once"

    A retry runs the whole handler again, and so does another worker when the first one dies. Write handlers that are safe to repeat. The same is true of Bull and BullMQ.

## Next

- [Tasks and jobs](tasks.md): delays, priorities, results and progress
- [Retries and failures](retries.md): backoff, time limits and failed jobs
- [Workers](workers.md): concurrency, rate limits, pause and shutdown

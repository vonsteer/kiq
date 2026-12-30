# Testing

`memoryBackend()` keeps jobs in the process, so tests need no database:

```ts
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createKiq, memoryBackend } from '@vonsteer/kiq';

test('greets', async () => {
  const kiq = createKiq({ backend: memoryBackend() });
  const greet = kiq.task('greet', async (name: string) => `Hello ${name}`);
  const worker = kiq.worker({ concurrency: 1 });
  await worker.start();

  const handle = await greet.kiq('Ada');
  assert.equal(await handle.result(), 'Hello Ada');

  await worker.close();
});
```

To use the same tasks in your app and in tests, create them in a function that takes the `kiq`:

```ts
import type { Kiq } from '@vonsteer/kiq';

export function createTasks(kiq: Kiq) {
  return {
    greet: kiq.task('greet', async (name: string) => `Hello ${name}`),
  };
}
```

To check that your code sends a job, without running it, don't start a worker and read the queue:

```ts
const [job] = await kiq.jobs({ queue: 'default', state: 'waiting' });
assert.deepEqual(job?.data, 'Ada');
```

The memory backend behaves like the others: the same test suite runs on all of them.

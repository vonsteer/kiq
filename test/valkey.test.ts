import { randomUUID } from 'node:crypto';
import { type Cluster, Redis } from 'iovalkey';
import { afterAll, expect, expectTypeOf, it } from 'vitest';
import { type ValkeyBackendOptions, valkeyBackend } from '../src/backends/valkey.js';
import { newJob, runConformance } from './conformance.js';
import { valkeyUrl } from './env.js';

const prefix = `test-${randomUUID()}`;
const client = new Redis(valkeyUrl);
const backend = valkeyBackend({ client, prefix });

afterAll(async () => {
  const keys = await client.keys(`${prefix}:*`);
  if (keys.length > 0) await client.unlink(...keys);
  await client.quit();
});

runConformance({
  name: 'valkey',
  makeBackend: async () => ({
    backend,
    otherProcess: valkeyBackend({ client, prefix }),
    corrupt: async ({ queue, id }) => {
      await client.hset(`${prefix}:{${queue}}:job:${id}`, 'job', JSON.stringify({ id, queue, opts: 'nope' }));
    },
  }),
});

it('wakes an idle worker over the second connection of iovalkey', async () => {
  const signal = new AbortController().signal;
  const watcher = backend.watch({ queue: 'wake' });
  await watcher.wait({ max: 1, ms: 5_000, signal });
  const woken = watcher.wait({ max: 1, ms: 5_000, signal });
  await backend.add(newJob({ queue: 'wake' }));
  expect(await woken).toBe(true);
  await watcher.close();
});

it('takes a cluster client', () => {
  expectTypeOf<Cluster>().toExtend<ValkeyBackendOptions['client']>();
});

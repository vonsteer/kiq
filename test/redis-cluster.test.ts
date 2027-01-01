import { randomUUID } from 'node:crypto';
import { Cluster } from 'ioredis';
import { afterAll, describe, expect, it } from 'vitest';
import { redisBackend } from '../src/backends/redis/index.js';
import { claimJobs, newJob, runConformance } from './conformance.js';

const address = process.env['KIQ_REDIS_CLUSTER'];

describe.skipIf(!address)('redis cluster (set KIQ_REDIS_CLUSTER=127.0.0.1:7100 to run)', () => {
  const prefix = `test-${randomUUID()}`;
  const [host = '', port] = (address ?? '').split(':');
  const client = new Cluster([{ host, port: Number(port) }], { lazyConnect: true });
  const backend = redisBackend({ client, prefix });

  afterAll(async () => {
    if (!address) return;
    for (const node of client.nodes('master')) {
      const keys = await node.keys(`${prefix}:*`);
      await Promise.all(keys.map((key) => node.unlink(key)));
    }
    await client.quit();
  });

  runConformance({
    name: 'redis cluster',
    makeBackend: async () => ({
      backend,
      corrupt: async ({ queue, id }) => {
        const body = JSON.stringify({ id, queue, opts: 'nope' });
        await client.hset(`${prefix}:{${queue}}:job:${id}`, 'job', body);
      },
    }),
  });

  it.each(['}', '{}', 'a}b', 'a{b'])('keeps queue %s on one node, apart from the others', async (queue) => {
    await backend.add(newJob({ queue, id: 'job', data: queue }));
    const [lease] = await claimJobs({ backend, queue, count: 1 });
    if (!lease) throw new Error('nothing was claimed');
    expect(lease.job.data).toBe(queue);
    expect(await backend.complete({ lease, result: null })).toBe(true);
    expect(await backend.rateLimit({ key: queue, max: 1, windowMs: 1_000 })).toBe(0);
  });
});

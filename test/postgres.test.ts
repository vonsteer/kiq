import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { migrations, postgresBackend } from '../src/backends/postgres/index.js';
import { createKiq } from '../src/kiq.js';
import { claimJobs, newJob, runConformance } from './conformance.js';
import { postgresUrl } from './env.js';

const schema = `kiq_test_${randomUUID().replaceAll('-', '')}`;
const pool = new pg.Pool({ connectionString: postgresUrl, max: 20 });
const backend = postgresBackend({ pool, schema });

beforeAll(async () => {
  for (const sql of migrations(schema)) await pool.query(sql);
});

afterAll(async () => {
  await pool.query(`DROP SCHEMA ${schema} CASCADE`);
  await pool.end();
});

runConformance({
  name: 'postgres',
  makeBackend: async () => ({
    backend,
    corrupt: async ({ queue, id }) => {
      await pool.query(`UPDATE ${schema}.jobs SET opts = '"nope"' WHERE queue = $1 AND id = $2`, [queue, id]);
    },
  }),
});

it('completes 1,000 jobs exactly once with 5 workers', async () => {
  const queue = randomUUID();
  const runs: number[] = [];
  const kiq = createKiq({ backend, idleWait: { minMs: 10, maxMs: 50 } });
  const task = kiq.task('count', { queue }, async (index: number) => void runs.push(index));
  const indexes = Array.from({ length: 1_000 }, (_, index) => index);
  await Promise.all(indexes.map((index) => task.kiq(index)));

  const workers = Array.from({ length: 5 }, () => kiq.worker({ queues: [queue], concurrency: 10 }));
  await Promise.all(workers.map((worker) => worker.start()));
  await expect
    .poll(() => kiq.counts({ queue }), { timeout: 30_000 })
    .toEqual({ waiting: 0, delayed: 0, active: 0, completed: 1_000, failed: 0 });
  await Promise.all(workers.map((worker) => worker.close()));
  expect(runs.toSorted((a, b) => a - b)).toEqual(indexes);
});

it('lets one of many concurrent adds replace an expired job', async () => {
  const job = newJob({ queue: randomUUID(), opts: { keepCompletedMs: 0 } });
  await backend.add(job);
  const [lease] = await claimJobs({ backend, queue: job.queue, count: 1 });
  if (!lease) throw new Error('nothing was claimed');
  await backend.complete({ lease, result: 1 });
  const added = await Promise.all(Array.from({ length: 10 }, () => backend.add(job)));
  expect(added.filter(({ created }) => created)).toHaveLength(1);
});

it('deletes expired jobs and closed rate limit windows while claiming', async () => {
  const queue = randomUUID();
  await backend.add(newJob({ queue, opts: { keepFailedMs: 0 } }));
  const [lease] = await claimJobs({ backend, queue, count: 1 });
  if (!lease) throw new Error('nothing was claimed');
  await backend.fail({ lease, error: 'boom' });
  await backend.rateLimit({ key: queue, max: 1, windowMs: 0 });
  await backend.claim({ queue, max: 1, leaseMs: 1_000 });
  const jobs = await pool.query(`SELECT 1 FROM ${schema}.jobs WHERE queue = $1`, [queue]);
  const windows = await pool.query(`SELECT 1 FROM ${schema}.rate_limits WHERE key = $1`, [queue]);
  expect([jobs.rowCount, windows.rowCount]).toEqual([0, 0]);
});

it('keeps null characters in payloads and errors', async () => {
  const job = newJob({ queue: randomUUID(), data: 'a\u0000b' });
  await backend.add(job);
  const [lease] = await claimJobs({ backend, queue: job.queue, count: 1 });
  if (!lease) throw new Error('nothing was claimed');
  expect(await backend.fail({ lease, error: 'c\u0000d' })).toBe(true);
  expect(await backend.get(job)).toMatchObject({ data: 'a\u0000b', error: 'c\u0000d' });
});

it.each(['Kiq', 'a-b', '1a', '', 'a"; DROP SCHEMA public; --', 'kiq\n'])('refuses schema %j', (name) => {
  expect(() => postgresBackend({ pool, schema: name })).toThrow('invalid schema name');
  expect(() => migrations(name)).toThrow('invalid schema name');
});

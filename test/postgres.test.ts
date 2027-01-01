import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import pg from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { migrations, postgresBackend } from '../src/backends/postgres/index.js';
import { AFTER_CHILDREN } from '../src/children.js';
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
    otherProcess: postgresBackend({ pool, schema }),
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

it('frees the deduplication id of a job whose row is gone', async () => {
  const queue = randomUUID();
  const opts = { deduplication: { id: 'x' } };
  await backend.add(newJob({ queue, id: 'gone', opts }));
  await pool.query(`DELETE FROM ${schema}.jobs WHERE queue = $1`, [queue]);
  expect(await backend.add(newJob({ queue, id: 'next', opts }))).toEqual({ id: 'next', created: true });
});

it('deletes the rows of deduplication ids when their jobs finish', async () => {
  const queue = randomUUID();
  await backend.add(newJob({ queue, opts: { deduplication: { id: 'ends', ttlMs: 1 } } }));
  await backend.add(newJob({ queue, opts: { deduplication: { id: 'held' } } }));
  const leases = await claimJobs({ backend, queue, count: 2 });
  await Promise.all(leases.map((lease) => backend.complete({ lease, result: null })));
  const { rows } = await pool.query(`SELECT key FROM ${schema}.deduplications WHERE queue = $1`, [queue]);
  expect(rows).toEqual([]);
});

it('completes a job whose deduplication id can not be freed, and frees the id later', async () => {
  const queue = randomUUID();
  const opts = { deduplication: { id: 'x' } };
  const query = async (text: string, values: unknown[]) => {
    if (/DELETE FROM .*deduplications/.test(text)) throw new Error('refused');
    return pool.query(text, values);
  };
  const broken = new Proxy(pool, {
    get: (target, key) => (key === 'query' ? query : Reflect.get(target, key)),
  });
  await backend.add(newJob({ queue, opts }));
  const [lease] = await claimJobs({ backend, queue, count: 1 });
  if (!lease) throw new Error('nothing was claimed');
  const unlucky = postgresBackend({ pool: broken, schema, wakeUp: false });
  expect(await unlucky.complete({ lease, result: null })).toBe(true);
  expect(await backend.add(newJob({ queue, opts }))).toMatchObject({ created: true });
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

it('deletes the rows of children together with their parent', async () => {
  const queue = randomUUID();
  const children = [{ queue, id: 'child', name: 'step' }];
  const parent = { ...newJob({ queue }), runAt: AFTER_CHILDREN, children };
  await backend.add(parent);
  const rows = () => pool.query(`SELECT child FROM ${schema}.children WHERE queue = $1`, [queue]);
  expect((await rows()).rowCount).toBe(1);
  await backend.remove(parent);
  expect((await rows()).rowCount).toBe(0);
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

const never = new AbortController().signal;

function openPool(options: pg.PoolConfig = {}): pg.Pool {
  const own = new pg.Pool({ connectionString: postgresUrl, ...options });
  own.on('error', () => {});
  return own;
}

async function listenersNamed(name: string): Promise<number[]> {
  const { rows } = await pool.query(
    "SELECT pid FROM pg_stat_activity WHERE application_name = $1 AND query LIKE 'LISTEN%'",
    [name],
  );
  return rows.map(({ pid }) => pid);
}

it('listens again after it lost the connection, and lets the pool end after close', async () => {
  const name = `lost-${randomUUID()}`;
  const own = openPool({ application_name: name });
  const queue = randomUUID();
  const watcher = postgresBackend({ pool: own, schema }).watch({ queue });
  const second = postgresBackend({ pool: own, schema }).watch({ queue });
  expect(await watcher.wait({ max: 1, ms: 5_000, signal: never })).toBe(true);
  const [pid] = await listenersNamed(name);
  const lost = watcher.wait({ max: 1, ms: 5_000, signal: never });
  await pool.query('SELECT pg_terminate_backend($1)', [pid]);
  expect(await lost).toBe(true);
  expect(await watcher.wait({ max: 1, ms: 5_000, signal: never })).toBe(true);
  expect(await listenersNamed(name)).not.toEqual([pid]);
  const woken = watcher.wait({ max: 1, ms: 5_000, signal: never });
  await backend.add(newJob({ queue }));
  expect(await woken).toBe(true);
  await Promise.all([watcher.close(), second.close()]);
  await own.end();
});

it('reports that it can not listen, and still polls', async () => {
  const own = openPool({ connectionString: 'postgres://127.0.0.1:1/none' });
  const watcher = postgresBackend({ pool: own, schema }).watch({ queue: 'q' });
  await expect(watcher.wait({ max: 1, ms: 5_000, signal: never })).rejects.toMatchObject({
    code: 'ECONNREFUSED',
  });
  await watcher.close();
  await own.end();
});

it('closes while the connection it wants to listen on fails', async () => {
  const own = openPool({ connectionString: 'postgres://127.0.0.1:1/none' });
  const watcher = postgresBackend({ pool: own, schema }).watch({ queue: 'q' });
  const waiting = watcher.wait({ max: 1, ms: 5_000, signal: AbortSignal.abort() });
  await watcher.close();
  expect(await waiting).toBe(false);
  await own.end();
});

it('gives the connection back once when it is lost during LISTEN', async () => {
  const own = openPool();
  own.on('connect', (client) => {
    client.query = () => {
      client.emit('error', new Error('lost'));
      return Promise.reject(new Error('no LISTEN here'));
    };
  });
  const watcher = postgresBackend({ pool: own, schema }).watch({ queue: 'q' });
  await expect(watcher.wait({ max: 1, ms: 5_000, signal: never })).rejects.toThrow('no LISTEN here');
  await watcher.close();
  await own.end();
});

it.each([
  ['the pool has one connection', { max: 1 }, true],
  ['wakeUp is false', {}, false],
])('wakes workers of its own process without listening when %s', async (_, options, wakeUp) => {
  const name = `quiet-${randomUUID()}`;
  const own = openPool({ application_name: name, ...options });
  const quiet = postgresBackend({ pool: own, schema, wakeUp });
  const queue = randomUUID();
  const watcher = quiet.watch({ queue });
  const woken = watcher.wait({ max: 1, ms: 5_000, signal: never });
  await quiet.add(newJob({ queue }));
  expect(await woken).toBe(true);
  expect(await listenersNamed(name)).toEqual([]);
  await watcher.close();
  await own.end();
});

it('keeps the listener while another worker still waits', async () => {
  const name = `shared-${randomUUID()}`;
  const own = openPool({ application_name: name });
  const shared = postgresBackend({ pool: own, schema });
  const [first, second] = [shared.watch({ queue: 'a' }), shared.watch({ queue: 'b' })];
  await Promise.all([first, second].map((watcher) => watcher.wait({ max: 1, ms: 5_000, signal: never })));
  await first.close();
  expect(await listenersNamed(name)).toHaveLength(1);
  await second.close();
  await expect.poll(() => listenersNamed(name)).toEqual([]);
  await own.end();
});

it('ignores a late error of a connection it already gave back', async () => {
  const own = openPool();
  const clients: pg.PoolClient[] = [];
  own.on('connect', (client) => void clients.push(client));
  const listening = postgresBackend({ pool: own, schema });
  const queue = randomUUID();
  const first = listening.watch({ queue });
  await first.wait({ max: 1, ms: 5_000, signal: never });
  await first.close();
  const second = listening.watch({ queue });
  await second.wait({ max: 1, ms: 5_000, signal: never });
  clients[0]?.emit('error', new Error('reset'));
  const woken = second.wait({ max: 1, ms: 5_000, signal: never });
  await backend.add(newJob({ queue }));
  expect(await woken).toBe(true);
  expect(clients).toHaveLength(2);
  await second.close();
  await own.end();
});

it('does not wake a worker for a job of another queue', async () => {
  const watcher = backend.watch({ queue: randomUUID() });
  await watcher.wait({ max: 1, ms: 5_000, signal: never });
  const woken = watcher.wait({ max: 1, ms: 300, signal: never });
  await backend.add(newJob({ queue: randomUUID() }));
  expect(await woken).toBe(false);
  await watcher.close();
});

it('refuses an event that is too big for NOTIFY', async () => {
  const sending = backend.events?.publish({ queue: 'q', message: 'x'.repeat(8_000) });
  await expect(sending).rejects.toThrow('the event is over 7,999 bytes');
});

describe('inTransaction', () => {
  const orders = createKiq({ backend, idleWait: { minMs: 5_000, maxMs: 5_000 } });

  async function transact<T>(end: 'COMMIT' | 'ROLLBACK', fn: () => Promise<T>): Promise<T> {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const result = await backend.inTransaction(client, fn);
      await client.query(end);
      return result;
    } finally {
      client.release();
    }
  }

  it('shows a job to workers once the transaction commits, and wakes them', async () => {
    const queue = randomUUID();
    const task = orders.task('bill', { queue }, async (id: number) => id * 2);
    const worker = orders.worker({ queues: [queue], concurrency: 1 });
    await worker.start();
    await sleep(500);
    const handle = await transact('COMMIT', async () => {
      const added = await task.kiq(21);
      expect(await added.state()).toBe('waiting');
      expect(await orders.counts({ queue })).toMatchObject({ waiting: 0, completed: 0 });
      return added;
    });
    expect(await handle.result({ timeout: 1_500 })).toBe(42);
    await worker.close();
  });

  it('forgets what it did when the transaction rolls back', async () => {
    const queue = randomUUID();
    const task = orders.task('refund', { queue }, async (_: number) => {});
    const kept = await task.kiq(1);
    const early = await task.kiq(2, { delay: 60_000 });
    const lost = await transact('ROLLBACK', async () => {
      expect(await kept.cancel()).toBe(true);
      expect(await early.runNow()).toBe(true);
      return task.kiq(3);
    });
    expect([await kept.state(), await early.state(), await lost.state()]).toEqual([
      'waiting',
      'delayed',
      null,
    ]);
  });

  it('holds a deduplication id from the add until the rollback, or until the job finishes', async () => {
    const task = orders.task('dedupe', { queue: randomUUID(), deduplication: { id: 'x' } }, async () => {});
    const lost = await transact('ROLLBACK', () => task.kiq());
    const added = Promise.withResolvers<void>();
    const [first, second] = await Promise.all([
      transact('COMMIT', async () => {
        const handle = await task.kiq();
        added.resolve();
        await sleep(200);
        return handle;
      }),
      added.promise.then(() => task.kiq()),
    ]);
    expect(first.id).not.toBe(lost.id);
    expect(second.id).toBe(first.id);
    await transact('ROLLBACK', () => first.cancel());
    expect((await task.kiq()).id).toBe(first.id);
  });

  it('adds and cancels the jobs of a flow together', async () => {
    const queue = randomUUID();
    const step = { task: { queue, name: 'step' }, data: null };
    const flow = { ...step, children: [step, step] };
    const lost = await transact('ROLLBACK', () => orders.flow(flow));
    expect(await lost.state()).toBeNull();
    const kept = await transact('COMMIT', async () => {
      const added = await orders.flow(flow);
      expect(await added.children[0]?.cancel()).toBe(true);
      return added;
    });
    expect(await kept.state()).toBe('failed');
    expect(await orders.counts({ queue })).toMatchObject({ waiting: 1, delayed: 0, failed: 1 });
    await transact('ROLLBACK', () => kept.children[1]?.cancel() ?? Promise.resolve(false));
    expect(await kept.children[1]?.state()).toBe('waiting');
  });

  it('uses the pool again for work that outlives the function', async () => {
    const job = newJob({ queue: randomUUID() });
    const late = await transact('ROLLBACK', async () => ({ added: sleep(50).then(() => backend.add(job)) }));
    expect(await late.added).toMatchObject({ created: true });
    expect(await backend.get(job)).toMatchObject({ state: 'waiting' });
  });
});

it('adds a job even when NOTIFY fails', async () => {
  const own = openPool();
  const query = async (text: string, values: unknown[]) => {
    if (text.includes('pg_notify')) throw new Error('refused');
    return own.query(text, values);
  };
  const deaf = new Proxy(own, { get: (target, key) => (key === 'query' ? query : Reflect.get(target, key)) });
  const job = newJob({ queue: randomUUID() });
  expect(await postgresBackend({ pool: deaf, schema }).add(job)).toMatchObject({ created: true });
  await own.end();
});

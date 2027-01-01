import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { AFTER_CHILDREN, refKey } from '../src/children.js';
import { createKiq } from '../src/kiq.js';
import type { Backend, JobOptions, JobRef, Lease, NewJob } from '../src/types.js';
import { isRealAws } from './env.js';

export interface ConformanceSetup {
  backend: Backend;
  /** Another connection to the same jobs, to add them from. `backend` if left out. */
  otherProcess?: Backend;
  /** Overwrites the stored `opts` of a job with something the decoder must reject. */
  corrupt(ref: JobRef): Promise<void>;
  /** For backends where a queue has to exist before the first `add`. */
  createQueue?(queue: string): Promise<void>;
}

const LONG_LEASE = 30_000;
const SHORT_LEASE = 1_000;
export const DEADLINE: number = isRealAws ? 30_000 : 8_000;
const FRESH = { attemptsMade: 0, stalledCount: 0 };

export function newJob(args: { queue: string; id?: string; data?: unknown; opts?: JobOptions }): NewJob {
  const createdAt = Date.now();
  const opts = args.opts ?? {};
  return {
    id: args.id ?? randomUUID(),
    queue: args.queue,
    name: 'test',
    data: args.data ?? { hello: 'world' },
    meta: { trace: 'abc' },
    opts,
    runAt: createdAt + (opts.delay ?? 0),
    createdAt,
  };
}

/** A job that waits for two children, and the `refKey` of each. */
function newParent(queue: string, opts: JobOptions = {}): { parent: NewJob; a: string; b: string } {
  const children = ['a', 'b'].map((id) => ({ queue: `other ${queue}`, id, name: `child ${id}` }));
  const [a = '', b = ''] = children.map(refKey);
  return { parent: { ...newJob({ queue, opts }), runAt: AFTER_CHILDREN, children }, a, b };
}

/** Claims until it has `count` jobs, because a backend may return fewer than it holds. */
export async function claimJobs(args: {
  backend: Backend;
  queue: string;
  count: number;
  leaseMs?: number;
}): Promise<Lease[]> {
  const { backend, queue, count, leaseMs = LONG_LEASE } = args;
  const leases: Lease[] = [];
  const deadline = Date.now() + DEADLINE;
  while (leases.length < count && Date.now() < deadline) {
    const claimed = await backend.claim({ queue, max: count - leases.length, leaseMs });
    leases.push(...claimed);
    if (claimed.length === 0) await sleep(20);
  }
  expect(leases).toHaveLength(count);
  return leases;
}

async function claimOne(args: { backend: Backend; queue: string; leaseMs?: number }): Promise<Lease> {
  const [lease] = await claimJobs({ ...args, count: 1 });
  if (!lease) throw new Error('nothing was claimed');
  return lease;
}

/** Adds a job to a queue without others, and lets it complete, or fail with `error`. */
async function finishJob(args: {
  backend: Backend;
  queue: string;
  id: string;
  opts?: JobOptions;
  error?: string;
}): Promise<void> {
  const { backend, queue, error } = args;
  expect(await backend.add(newJob(args))).toMatchObject({ created: true });
  const lease = await claimOne({ backend, queue });
  await (error === undefined ? backend.complete({ lease, result: null }) : backend.fail({ lease, error }));
  await sleep(3);
}

async function waitUntilMissing(backend: Backend, ref: JobRef): Promise<void> {
  await expect.poll(() => backend.get(ref), { timeout: DEADLINE, interval: 50 }).toBeNull();
}

export function runConformance(args: { name: string; makeBackend: () => Promise<ConformanceSetup> }): void {
  describe(`${args.name} conformance`, () => {
    let setup: ConformanceSetup;
    let backend: Backend;

    beforeAll(async () => {
      setup = await args.makeBackend();
      backend = setup.backend;
    });
    afterAll(() => backend?.close());

    async function makeQueue(): Promise<string> {
      const queue = `q-${randomUUID()}`;
      await setup.createQueue?.(queue);
      return queue;
    }

    it('1. returns an added job with its state', async () => {
      const queue = await makeQueue();
      const waiting = newJob({ queue, opts: { attempts: 3, backoff: { type: 'fixed', delay: 5 } } });
      const delayed = newJob({ queue, opts: { delay: 60_000 } });
      expect(await backend.add(waiting)).toEqual({ id: waiting.id, created: true });
      await backend.add(delayed);
      expect(await backend.get(waiting)).toEqual({ ...waiting, ...FRESH, state: 'waiting' });
      expect(await backend.get(delayed)).toEqual({ ...delayed, ...FRESH, state: 'delayed' });
      expect(await backend.get({ queue, id: 'missing' })).toBeNull();
    });

    it('2. ignores a second add with the same id', async () => {
      const queue = await makeQueue();
      const job = newJob({ queue, id: 'same', data: 'first' });
      await backend.add(job);
      expect(await backend.add({ ...job, data: 'second' })).toEqual({ id: 'same', created: false });
      expect(await backend.get(job)).toMatchObject({ data: 'first' });
      expect((await backend.counts({ queue })).waiting).toBe(1);
      const other = await makeQueue();
      expect(await backend.add({ ...job, queue: other })).toEqual({ id: 'same', created: true });
    });

    it('2b. returns the unfinished job that holds the deduplication id, or rejects', async () => {
      const queue = await makeQueue();
      const opts = { deduplication: { id: 'x' } };
      if (!backend.capabilities.deduplication) {
        const job = { queue, name: 'test', data: null, opts };
        await expect(createKiq({ backend }).add(job)).rejects.toMatchObject({ code: 'KIQ_UNSUPPORTED' });
        return;
      }
      const isHeld = async () =>
        expect(await backend.add(newJob({ queue, id: 'b', opts }))).toEqual({ id: 'a', created: false });
      expect(await backend.add(newJob({ queue, id: 'a', opts }))).toEqual({ id: 'a', created: true });
      await isHeld();
      const first = await claimOne({ backend, queue });
      await isHeld();
      await backend.retry({ lease: first, error: 'boom', runAt: Date.now() + 100 });
      await isHeld();
      expect(await backend.get({ queue, id: 'b' })).toBeNull();
      expect(await backend.counts({ queue })).toMatchObject({ waiting: 0, delayed: 1 });

      const other = { ...opts, deduplication: { id: 'y' } };
      expect(await backend.add(newJob({ queue, id: 'c', opts: other }))).toMatchObject({ created: true });
      const elsewhere = newJob({ queue: await makeQueue(), id: 'b', opts });
      expect(await backend.add(elsewhere)).toEqual({ id: 'b', created: true });
    });

    it('2c. frees the deduplication id when the job completes, fails or is removed', async () => {
      if (!backend.capabilities.deduplication) return;
      const queue = await makeQueue();
      const opts = { deduplication: { id: 'x' } };
      await finishJob({ backend, queue, id: 'completed', opts });
      await finishJob({ backend, queue, id: 'forgotten', opts: { ...opts, keepCompletedMs: 0 } });
      await finishJob({ backend, queue, id: 'failed', opts, error: 'boom' });
      for (const id of ['removed', 'last']) {
        expect(await backend.add(newJob({ queue, id, opts }))).toEqual({ id, created: true });
        expect(await backend.remove({ queue, id })).toBe(true);
      }
    });

    it('2d. holds the deduplication id for ttlMs, unless the job is removed', async () => {
      if (!backend.capabilities.deduplication) return;
      const queue = await makeQueue();
      const ttlMs = isRealAws ? 6_000 : 1_500;
      const opts = { keepCompletedMs: 0, deduplication: { id: 'x', ttlMs } };
      const add = (id: string) => backend.add(newJob({ queue, id, opts }));
      await add('removed');
      await backend.remove({ queue, id: 'removed' });
      const startedAt = Date.now();
      await finishJob({ backend, queue, id: 'a', opts });
      expect(await add('b')).toEqual({ id: 'a', created: false });
      await expect.poll(() => add('b'), { timeout: DEADLINE }).toEqual({ id: 'b', created: true });
      expect(Date.now() - startedAt).toBeGreaterThan(ttlMs - 100);
      expect(await add('c')).toEqual({ id: 'b', created: false });
    });

    it('2e. leaves the deduplication id alone when the job itself exists', async () => {
      if (!backend.capabilities.deduplication) return;
      const queue = await makeQueue();
      const opts = { jobId: 'same', deduplication: { id: 'x' } };
      const plain = newJob({ queue, id: 'same', opts: { jobId: 'same', keepCompletedMs: 0 } });
      await backend.add(plain);
      expect(await backend.add({ ...plain, opts })).toEqual({ id: 'same', created: false });
      await backend.remove(plain);
      await finishJob({ backend, queue, id: 'same', opts: { ...opts, keepCompletedMs: 0 } });
      await backend.add(plain);
      const next = newJob({ queue, id: 'next', opts: { deduplication: { id: 'x' } } });
      expect(await backend.add(next)).toEqual({ id: 'next', created: true });
    });

    it('2f. holds the deduplication id again when a failed job runs again, if it is free', async () => {
      if (!backend.capabilities.deduplication) return;
      const queue = await makeQueue();
      const opts = { deduplication: { id: 'x' } };
      const add = (id: string) => backend.add(newJob({ queue, id, opts }));
      await finishJob({ backend, queue, id: 'a', opts, error: 'boom' });
      expect(await backend.runNow({ queue, id: 'a' })).toBe(true);
      expect(await add('b')).toEqual({ id: 'a', created: false });
      const lease = await claimOne({ backend, queue });
      await backend.fail({ lease, error: 'boom' });
      expect(await add('b')).toEqual({ id: 'b', created: true });
      expect(await backend.runNow({ queue, id: 'a' })).toBe(true);
      expect(await add('c')).toEqual({ id: 'b', created: false });
      expect(await backend.remove({ queue, id: 'a' })).toBe(true);
      expect(await add('c')).toEqual({ id: 'b', created: false });
    });

    it('2g. does not hold the deduplication id again once ttlMs is over', async () => {
      if (!backend.capabilities.deduplication) return;
      const queue = await makeQueue();
      const opts = { deduplication: { id: 'x', ttlMs: 1 } };
      await finishJob({ backend, queue, id: 'a', opts, error: 'boom' });
      expect(await backend.runNow({ queue, id: 'a' })).toBe(true);
      const add = () => backend.add(newJob({ queue, id: 'b', opts: { deduplication: { id: 'x' } } }));
      await expect.poll(add, { timeout: DEADLINE }).toEqual({ id: 'b', created: true });
    });

    it('2h. makes one job when many are added at once with a deduplication id', async () => {
      if (!backend.capabilities.deduplication) return;
      const queue = await makeQueue();
      const opts = { deduplication: { id: 'x' } };
      for (const round of ['first', 'second']) {
        const results = await Promise.all(
          Array.from({ length: 20 }, (_, index) => {
            const process = index % 2 === 0 ? backend : (setup.otherProcess ?? backend);
            return process.add(newJob({ queue, id: `${round}-${index}`, opts }));
          }),
        );
        const created = results.filter((result) => result.created);
        expect(created).toHaveLength(1);
        expect(new Set(results.map(({ id }) => id))).toEqual(new Set([created[0]?.id]));
        const lease = await claimOne({ backend, queue });
        expect(lease.job.id).toBe(created[0]?.id);
        await backend.complete({ lease, result: null });
      }
      expect(await backend.counts({ queue })).toMatchObject({ waiting: 0, completed: 2 });
    });

    it('3. claims a delayed job only once it is due', async () => {
      const queue = await makeQueue();
      const job = newJob({ queue, opts: { delay: 1_500 } });
      await backend.add(job);
      expect(await backend.claim({ queue, max: 1, leaseMs: LONG_LEASE })).toEqual([]);
      const lease = await claimOne({ backend, queue });
      expect(lease.job.id).toBe(job.id);
      expect(Date.now()).toBeGreaterThanOrEqual(job.runAt);
    });

    it('4. claims by priority, then due time, then age, or rejects priority', async () => {
      const queue = await makeQueue();
      if (!backend.capabilities.priority) {
        const job = newJob({ queue, opts: { priority: 1 } });
        await expect(backend.add(job)).rejects.toMatchObject({ code: 'KIQ_UNSUPPORTED' });
        return;
      }
      const at = Date.now() - 1_000;
      const add = (id: string, priority: number, runAt: number, createdAt: number) =>
        backend.add({ ...newJob({ queue, id, opts: { priority } }), runAt, createdAt });
      await add('low', 2_000_000, at - 500, at);
      await add('later', 1, at + 10, at);
      await add('younger', 1, at, at + 1);
      await add('z-first', 1, at, at);
      await add('a-second', 1, at, at);
      await add('urgent', 0, at + 20, at);
      const leases = await claimJobs({ backend, queue, count: 6 });
      expect(leases.map((lease) => lease.job.id)).toEqual([
        'urgent',
        'z-first',
        'a-second',
        'younger',
        'later',
        'low',
      ]);
    });

    it('5. never claims more than max', async () => {
      const queue = await makeQueue();
      for (let i = 0; i < 5; i++) await backend.add(newJob({ queue }));
      let claimed: Lease[] = [];
      const claim = async (): Promise<number> => {
        claimed = await backend.claim({ queue, max: 2, leaseMs: LONG_LEASE });
        return claimed.length;
      };
      await expect.poll(claim).toBeGreaterThan(0);
      expect(claimed.length).toBeLessThanOrEqual(2);
    });

    it('6. does not claim a job again while its lease is valid', async () => {
      const queue = await makeQueue();
      await backend.add(newJob({ queue }));
      const lease = await claimOne({ backend, queue });
      expect(lease).toMatchObject({ stalled: false, job: { state: 'active', attemptsMade: 1 } });
      expect(lease.job.startedAt).toBeGreaterThan(0);
      expect(await backend.claim({ queue, max: 1, leaseMs: LONG_LEASE })).toEqual([]);
    });

    it('7. claims a job again after its lease ran out', async () => {
      const queue = await makeQueue();
      await backend.add(newJob({ queue }));
      const first = await claimOne({ backend, queue, leaseMs: SHORT_LEASE });
      const second = await claimOne({ backend, queue });
      expect(second.token).not.toBe(first.token);
      expect(second).toMatchObject({ stalled: true, job: { attemptsMade: 2, stalledCount: 1 } });
    });

    it('8. changes nothing for an old token', async () => {
      const queue = await makeQueue();
      const job = newJob({ queue });
      await backend.add(job);
      const lease = await claimOne({ backend, queue, leaseMs: SHORT_LEASE });
      await claimOne({ backend, queue });
      const before = await backend.get(job);
      expect(await backend.extend({ lease, leaseMs: LONG_LEASE })).toBe(false);
      expect(await backend.update({ lease, change: { data: 1 } })).toBe(false);
      expect(await backend.complete({ lease, result: 1 })).toBe(false);
      expect(await backend.retry({ lease, error: 'x', runAt: 0 })).toBe(false);
      expect(await backend.fail({ lease, error: 'x' })).toBe(false);
      expect(await backend.release({ lease })).toBe(false);
      expect(await backend.get(job)).toEqual(before);
    });

    it('8b. keeps a job past its first lease when it is extended', async () => {
      const queue = await makeQueue();
      await backend.add(newJob({ queue }));
      const lease = await claimOne({ backend, queue, leaseMs: SHORT_LEASE });
      expect(await backend.extend({ lease, leaseMs: LONG_LEASE })).toBe(true);
      await sleep(SHORT_LEASE + 200);
      expect(await backend.claim({ queue, max: 1, leaseMs: LONG_LEASE })).toEqual([]);
      expect(await backend.complete({ lease, result: null })).toBe(true);
      expect(await backend.complete({ lease, result: null })).toBe(false);
    });

    it('9. retries at runAt and releases without using an attempt', async () => {
      const queue = await makeQueue();
      const job = newJob({ queue });
      await backend.add(job);
      const first = await claimOne({ backend, queue });
      expect(await backend.release({ lease: first })).toBe(true);
      expect(await backend.get(job)).toMatchObject({ state: 'waiting', attemptsMade: 0 });

      const second = await claimOne({ backend, queue });
      expect(second).toMatchObject({ stalled: false, job: { attemptsMade: 1 } });
      const runAt = Date.now() + 1_500;
      expect(await backend.retry({ lease: second, error: 'boom', runAt })).toBe(true);
      expect(await backend.get(job)).toMatchObject({ state: 'delayed', runAt, lastError: 'boom' });
      expect(await backend.claim({ queue, max: 1, leaseMs: LONG_LEASE })).toEqual([]);

      const third = await claimOne({ backend, queue });
      expect(Date.now()).toBeGreaterThanOrEqual(runAt);
      expect(third).toMatchObject({ stalled: false, job: { attemptsMade: 2, stalledCount: 0 } });
      await backend.complete({ lease: third, result: 'ok' });
      expect(await backend.get(job)).toMatchObject({ state: 'completed', result: 'ok', lastError: 'boom' });
    });

    it('9b. changes the data and the progress of a running job, also for its next runs', async () => {
      const queue = await makeQueue();
      const job = newJob({ queue, data: 'old' });
      await backend.add(job);
      const first = await claimOne({ backend, queue });
      expect(first.job).not.toHaveProperty('progress');
      expect(await backend.update({ lease: first, change: { data: { page: 2 } } })).toBe(true);
      expect(await backend.update({ lease: first, change: { progress: 0 } })).toBe(true);
      expect(await backend.update({ lease: first, change: { progress: [1, 'é'] } })).toBe(true);
      const changed = { data: { page: 2 }, progress: [1, 'é'] };
      expect(await backend.get(job)).toMatchObject({ state: 'active', ...changed });

      await backend.retry({ lease: first, error: 'x', runAt: Date.now() });
      expect(await backend.update({ lease: first, change: { progress: 'late' } })).toBe(false);
      const second = await claimOne({ backend, queue });
      expect(second.job).toMatchObject(changed);
      await backend.complete({ lease: second, result: 1 });
      expect(await backend.get(job)).toMatchObject({ state: 'completed', ...changed });
    });

    it('9c. forgets the progress when a finished job is added again', async () => {
      const queue = await makeQueue();
      const job = newJob({ queue, opts: { keepCompletedMs: 1 } });
      await backend.add(job);
      const lease = await claimOne({ backend, queue });
      await backend.update({ lease, change: { progress: 50 } });
      await backend.complete({ lease, result: null });
      await waitUntilMissing(backend, job);
      await backend.add(job);
      expect(await backend.get(job)).not.toHaveProperty('progress');
    });

    it('10. keeps a finished job for as long as asked, then frees its id', async () => {
      const queue = await makeQueue();
      const kept = newJob({ queue, id: 'kept', opts: { keepCompletedMs: 1_000 } });
      await backend.add(kept);
      await backend.complete({ lease: await claimOne({ backend, queue }), result: { sum: 3 } });
      expect(await backend.get(kept)).toMatchObject({ state: 'completed', result: { sum: 3 } });
      expect(await backend.add(kept)).toMatchObject({ created: false });

      const failed = newJob({ queue, id: 'failed', opts: { keepFailedMs: 60_000 } });
      await backend.add(failed);
      await backend.fail({ lease: await claimOne({ backend, queue }), error: 'boom' });
      const record = await backend.get(failed);
      expect(record).toMatchObject({ state: 'failed', error: 'boom' });
      expect(record && 'finishedAt' in record && record.finishedAt).toBeGreaterThanOrEqual(failed.createdAt);

      await waitUntilMissing(backend, kept);
      expect((await backend.counts({ queue })).completed).toBe(0);
      expect(await backend.list({ queue, state: 'completed', limit: 10 })).toEqual([]);
      expect(await backend.add(kept)).toMatchObject({ created: true });
    });

    it('10b. forgets a finished job at once when it is kept for 0 ms', async () => {
      const queue = await makeQueue();
      const job = newJob({ queue, id: 'again', opts: { keepCompletedMs: 0 } });
      await backend.add(job);
      await backend.complete({ lease: await claimOne({ backend, queue }), result: 1 });
      expect(await backend.get(job)).toBeNull();
      expect(await backend.add(job)).toMatchObject({ created: true });
      expect((await claimOne({ backend, queue })).job).toMatchObject({ id: 'again', attemptsMade: 1 });
    });

    /** SQS only counts jobs that set a count, so that other jobs cost nothing extra. */
    const counted = args.name === 'sqs' ? { keepCompletedCount: 10 } : {};

    it('10c. keeps only the newest finished jobs of a state, or rejects the count', async () => {
      const queue = await makeQueue();
      if (!backend.capabilities.keepCounts) {
        const job = { queue, name: 'test', data: null, opts: { keepFailedCount: 1 } };
        await expect(createKiq({ backend }).add(job)).rejects.toMatchObject({ code: 'KIQ_UNSUPPORTED' });
        return;
      }
      const kept = async (state: 'completed' | 'failed') =>
        (await backend.list({ queue, state, limit: 10 })).map(({ id }) => id);

      for (const id of ['a', 'b']) await finishJob({ backend, queue, id, opts: counted });
      await finishJob({ backend, queue, id: 'x', opts: { keepFailedCount: 1 }, error: 'boom' });
      await finishJob({ backend, queue, id: 'c', opts: { keepCompletedCount: 2, keepFailedCount: 1 } });
      expect(await kept('completed')).toEqual(['b', 'c']);
      expect(await kept('failed')).toEqual(['x']);
      expect(await backend.counts({ queue })).toMatchObject({ completed: 2, failed: 1 });
      expect(await backend.get({ queue, id: 'a' })).toBeNull();
      await finishJob({ backend, queue, id: 'a', opts: { keepCompletedCount: 2 } });
      expect(await kept('completed')).toEqual(['c', 'a']);

      expect(await backend.runNow({ queue, id: 'x' })).toBe(true);
      const again = await claimOne({ backend, queue });
      await finishJob({ backend, queue, id: 'y', opts: { keepFailedCount: 1 }, error: 'boom' });
      expect(await backend.get({ queue, id: 'x' })).toMatchObject({ state: 'active' });
      await backend.fail({ lease: again, error: 'boom' });
      expect(await kept('failed')).toEqual(['x']);

      await finishJob({ backend, queue, id: 'none', opts: { keepCompletedCount: 0 } });
      expect(await kept('completed')).toEqual(['c', 'a']);
    });

    it('10d. does not count expired jobs as kept', async () => {
      if (!backend.capabilities.keepCounts) return;
      const queue = await makeQueue();
      const id = (name: string) => ({ backend, queue, id: name });
      await finishJob({ ...id('a'), opts: counted });
      await finishJob({ ...id('short'), opts: { ...counted, keepCompletedMs: 50 } });
      await waitUntilMissing(backend, { queue, id: 'short' });
      await finishJob({ ...id('b'), opts: { keepCompletedCount: 2 } });
      expect(await backend.counts({ queue })).toMatchObject({ completed: 2 });
      expect(await backend.get({ queue, id: 'a' })).toMatchObject({ state: 'completed' });
      await finishJob({ ...id('last'), opts: { keepCompletedCount: 5, keepCompletedMs: 50 } });
      await waitUntilMissing(backend, { queue, id: 'last' });
    });

    it('10e. ends with the count when many jobs finish at once', async () => {
      if (!backend.capabilities.keepCounts) return;
      const queue = await makeQueue();
      const opts = { keepCompletedCount: 3 };
      await Promise.all(Array.from({ length: 40 }, () => backend.add(newJob({ queue, opts }))));
      const leases = await claimJobs({ backend, queue, count: 40 });
      await Promise.all(leases.map((lease) => backend.complete({ lease, result: null })));
      await finishJob({ backend, queue, id: 'last', opts });
      expect(await backend.counts({ queue })).toMatchObject({ completed: 3 });
      expect(await backend.get({ queue, id: 'last' })).toMatchObject({ state: 'completed' });
    });

    it('11. removes waiting and delayed jobs only', async () => {
      const queue = await makeQueue();
      const active = newJob({ queue });
      await backend.add(active);
      const lease = await claimOne({ backend, queue });
      expect(await backend.remove(active)).toBe(false);
      await backend.complete({ lease, result: null });
      expect(await backend.remove(active)).toBe(false);

      const waiting = newJob({ queue });
      const delayed = newJob({ queue, opts: { delay: 60_000 } });
      await backend.add(waiting);
      await backend.add(delayed);
      expect(await backend.remove(waiting)).toBe(true);
      expect(await backend.remove(delayed)).toBe(true);
      expect(await backend.remove(waiting)).toBe(false);
      expect(await backend.get(waiting)).toBeNull();
      expect(await backend.claim({ queue, max: 5, leaseMs: LONG_LEASE })).toEqual([]);
    });

    it('11b. runs a delayed job early, and keeps the attempts it used', async () => {
      const queue = await makeQueue();
      const job = newJob({ queue, opts: { delay: 60_000 } });
      await backend.add(job);
      expect(await backend.runNow(job)).toBe(true);
      expect(await backend.get(job)).toMatchObject({ state: 'waiting', attemptsMade: 0 });
      const first = await claimOne({ backend, queue });
      expect(await backend.runNow(job)).toBe(false);
      await backend.retry({ lease: first, error: 'boom', runAt: Date.now() + 60_000 });
      expect(await backend.runNow(job)).toBe(true);
      expect(await backend.runNow(job)).toBe(true);
      const second = await claimOne({ backend, queue });
      expect(second).toMatchObject({ stalled: false, job: { attemptsMade: 2, lastError: 'boom' } });
      await backend.complete({ lease: second, result: 1 });
      expect(await backend.runNow(job)).toBe(false);
      expect(await backend.runNow({ queue, id: 'missing' })).toBe(false);
      expect(await backend.claim({ queue, max: 5, leaseMs: LONG_LEASE })).toEqual([]);
    });

    it('11c. runs a failed job again with all its attempts, and no longer lets it expire', async () => {
      const queue = await makeQueue();
      const job = newJob({ queue, data: { to: 'ada' }, opts: { keepFailedMs: 1_000 } });
      await backend.add(job);
      const first = await claimOne({ backend, queue });
      await backend.update({ lease: first, change: { progress: 50 } });
      await backend.fail({ lease: first, error: 'boom' });
      expect(await backend.runNow(job)).toBe(true);
      const again = { data: { to: 'ada' }, progress: 50, attemptsMade: 0, stalledCount: 0 };
      const record = await backend.get(job);
      expect(record).toMatchObject({ state: 'waiting', ...again });
      expect(record).not.toHaveProperty('lastError');
      expect(record).not.toHaveProperty('finishedAt');
      expect(await backend.counts({ queue })).toMatchObject({ waiting: 1, failed: 0 });
      await sleep(1_200);
      const second = await claimOne({ backend, queue });
      expect(second).toMatchObject({ stalled: false, job: { ...again, attemptsMade: 1 } });
      await backend.fail({ lease: second, error: 'bang' });
      expect(await backend.get(job)).toMatchObject({ state: 'failed', error: 'bang' });
      await waitUntilMissing(backend, job);
      expect(await backend.runNow(job)).toBe(false);
    });

    it('12. lists jobs of one state, oldest first', async () => {
      const queue = await makeQueue();
      const at = Date.now();
      for (const [id, age] of [
        ['b', 2],
        ['a', 3],
        ['c', 1],
      ] as const) {
        await backend.add({ ...newJob({ queue, id }), createdAt: at - age });
      }
      await backend.add(newJob({ queue, id: 'later', opts: { delay: 60_000 } }));
      const list = await backend.list({ queue, state: 'waiting', limit: 2 });
      expect(list.map((job) => job.id)).toEqual(['a', 'b']);
      expect(await backend.list({ queue, state: 'delayed', limit: 9 })).toMatchObject([{ id: 'later' }]);
    });

    it('13. counts jobs by state', async () => {
      const queue = await makeQueue();
      for (let i = 0; i < 6; i++) await backend.add(newJob({ queue }));
      for (let i = 0; i < 2; i++) await backend.add(newJob({ queue, opts: { delay: 60_000 } }));
      const [done, failed] = await claimJobs({ backend, queue, count: 3 });
      if (!done || !failed) throw new Error('missing leases');
      await backend.complete({ lease: done, result: null });
      await backend.fail({ lease: failed, error: 'x' });
      expect(await backend.counts({ queue })).toEqual({
        waiting: 3,
        delayed: 2,
        active: 1,
        completed: 1,
        failed: 1,
      });
    });

    it('14. limits calls per window', async () => {
      const limit = { key: randomUUID(), max: 2, windowMs: 1_500 };
      const untilNextWindow = limit.windowMs - (Date.now() % limit.windowMs);
      if (untilNextWindow < 750) await sleep(untilNextWindow + 5);
      expect(await backend.rateLimit(limit)).toBe(0);
      expect(await backend.rateLimit(limit)).toBe(0);
      const wait = await backend.rateLimit(limit);
      expect(wait).toBeGreaterThan(0);
      expect(wait).toBeLessThanOrEqual(limit.windowMs);
      await sleep(wait + 20);
      expect(await backend.rateLimit(limit)).toBe(0);
    });

    it('14b. remembers which queues are paused, for every process', async () => {
      const [first, second] = [await makeQueue(), await makeQueue()];
      const other = setup.otherProcess ?? backend;
      const pausedHere = async () =>
        (await other.pausedQueues()).filter((queue) => [first, second].includes(queue)).sort();
      expect(await pausedHere()).toEqual([]);
      for (const queue of [first, second, first]) await backend.setPaused({ queue, paused: true });
      expect(await pausedHere()).toEqual([first, second].sort());
      await backend.setPaused({ queue: first, paused: false });
      expect(await pausedHere()).toEqual([second]);
      for (const queue of [second, second]) await backend.setPaused({ queue, paused: false });
      expect(await pausedHere()).toEqual([]);
    });

    it('15. gives every job to exactly one of 5 claimers', async () => {
      const queue = await makeQueue();
      const jobs = Array.from({ length: 200 }, () => newJob({ queue }));
      await Promise.all(jobs.map((job) => backend.add(job)));
      const claimed: string[] = [];
      const deadline = Date.now() + 20_000;
      const claimer = async () => {
        while (claimed.length < jobs.length && Date.now() < deadline) {
          const leases = await backend.claim({ queue, max: 7, leaseMs: LONG_LEASE });
          claimed.push(...leases.map((lease) => lease.job.id));
        }
      };
      await Promise.all(Array.from({ length: 5 }, claimer));
      expect(claimed.toSorted()).toEqual(jobs.map((job) => job.id).toSorted());
    }, 30_000);

    it('16. round-trips a payload just under the limit', async () => {
      const queue = await makeQueue();
      const data = 'é'.repeat((backend.capabilities.maxPayloadBytes - 1_024) / 2);
      const job = newJob({ queue, data });
      await backend.add(job);
      const lease = await claimOne({ backend, queue });
      expect(lease.job.data === data).toBe(true);
    }, 60_000);

    it('16b. tells when the next job may start', async () => {
      const queue = await makeQueue();
      const later = newJob({ queue, opts: { delay: 60_000 } });
      const sooner = newJob({ queue, opts: { delay: 30_000, priority: 5 } });
      const waiting = newJob({ queue, opts: { priority: 9 } });
      if (!backend.nextRunAt) return;
      expect(await backend.nextRunAt({ queue })).toBe(Number.POSITIVE_INFINITY);
      await backend.add(later);
      expect(await backend.nextRunAt({ queue })).toBe(later.runAt);
      await backend.add(sooner);
      expect(await backend.nextRunAt({ queue })).toBe(sooner.runAt);
      await backend.add(waiting);
      expect(await backend.nextRunAt({ queue })).toBeLessThanOrEqual(Date.now());
      await claimOne({ backend, queue });
      expect(await backend.nextRunAt({ queue })).toBe(sooner.runAt);
    });

    it('16c. wakes a worker for a job that is added, given back or retried', async () => {
      const queue = await makeQueue();
      const other = setup.otherProcess ?? backend;
      const watcher = backend.watch({ queue });
      const wait = (ms: number, signal = new AbortController().signal) =>
        watcher.wait({ max: 1, ms, signal });
      const untilQuiet = () => expect.poll(() => wait(1_000), { timeout: DEADLINE }).toBe(false);

      const forAdd = wait(5_000);
      await other.add(newJob({ queue }));
      expect(await forAdd).toBe(true);
      await untilQuiet();

      const forRelease = wait(5_000);
      await other.release({ lease: await claimOne({ backend: other, queue }) });
      expect(await forRelease).toBe(true);
      await untilQuiet();

      const lease = await claimOne({ backend: other, queue });
      await other.retry({ lease, error: 'x', runAt: Date.now() });
      expect(await wait(5_000)).toBe(true);
      await untilQuiet();

      const closing = new AbortController();
      const aborted = wait(5_000, closing.signal);
      closing.abort();
      expect(await aborted).toBe(false);
      await watcher.close();
    });

    it('16d. brings messages to every process that listens to the queue, in order', async () => {
      const { events } = backend;
      const other = (setup.otherProcess ?? backend).events;
      expect(backend.capabilities.events ?? false).toBe(events !== undefined);
      if (!events || !other) return;
      const [queue, quiet] = [await makeQueue(), await makeQueue()];
      const heard = { here: [''], there: [''], quiet: [''] };
      const listenTo = async (bus: typeof events, name: keyof typeof heard) => {
        const onMessage = (message: string) => void heard[name].push(message);
        const of = name === 'quiet' ? quiet : queue;
        const subscription = bus.subscribe({ queue: of, onMessage, onLost: () => {} });
        await subscription.ready;
        return subscription;
      };
      const here = await listenTo(events, 'here');
      const there = await listenTo(other, 'there');
      const nobody = await listenTo(events, 'quiet');

      const many = Array.from({ length: 50 }, (_, index) => `message ${index}`);
      const messages = ['first', 'same', 'same', '{"text":"é \\u0000 \n"}', ...many];
      await other.publish({ queue, message: 'first' });
      await Promise.all(messages.slice(1).map((message) => other.publish({ queue, message })));
      await expect.poll(() => heard.there, { timeout: DEADLINE }).toEqual(['', ...messages]);
      await expect.poll(() => heard.here, { timeout: DEADLINE }).toEqual(['', ...messages]);
      here.close();
      await events.publish({ queue, message: 'last' });
      await expect.poll(() => heard.there.at(-1), { timeout: DEADLINE }).toBe('last');
      expect(heard.here.at(-1)).not.toBe('last');
      expect(heard.quiet).toEqual(['']);
      there.close();
      nobody.close();
    });

    it('17. rejects a corrupted record', async () => {
      const queue = await makeQueue();
      const job = newJob({ queue });
      await backend.add(job);
      await setup.corrupt(job);
      await expect(backend.get(job)).rejects.toMatchObject({ code: 'KIQ_CORRUPT_JOB' });
    });

    it('17b. fails a corrupted job on claim, without losing the jobs around it', async () => {
      const queue = await makeQueue();
      const [bad, good] = [newJob({ queue, id: 'bad' }), newJob({ queue, id: 'good' })];
      await backend.add(bad);
      await backend.add(good);
      await setup.corrupt(bad);
      expect((await claimOne({ backend, queue })).job.id).toBe('good');
      await expect
        .poll(() => backend.counts({ queue }), { timeout: DEADLINE })
        .toMatchObject({ waiting: 0, active: 1, failed: 1 });
      expect(await backend.list({ queue, state: 'failed', limit: 10 })).toEqual([]);
    });

    it('18. holds a job back until all its children are recorded, or rejects it', async () => {
      const queue = await makeQueue();
      const { children } = backend;
      expect(backend.capabilities.flows ?? false).toBe(children !== undefined);
      if (!children) {
        const flow = { task: { queue, name: 'test' }, data: null };
        await expect(createKiq({ backend }).flow(flow)).rejects.toMatchObject({ code: 'KIQ_UNSUPPORTED' });
        return;
      }
      const { parent, a, b } = newParent(queue);
      const asked = { ...parent, afterChildren: true };
      expect(await backend.add(parent)).toEqual({ id: parent.id, created: true });
      expect(await backend.get(parent)).toEqual({ ...parent, ...FRESH, state: 'delayed' });
      expect(await children.results(parent)).toEqual(new Map());
      expect(await backend.runNow(parent)).toBe(false);
      expect(await backend.runNow(asked)).toBe(false);

      await children.record({ parent, child: a, result: { n: 1 } });
      await children.record({ parent, child: a, result: { n: 2 } });
      await children.record({ parent, child: 'unknown', result: 3 });
      await children.record({ parent: { queue, id: 'missing' }, child: a, result: 4 });
      expect(await children.results(parent)).toEqual(new Map([[a, { n: 1 }]]));
      expect(await backend.runNow(asked)).toBe(false);
      expect(await backend.claim({ queue, max: 1, leaseMs: LONG_LEASE })).toEqual([]);

      await children.record({ parent, child: b, result: null });
      expect(await backend.runNow(asked)).toBe(true);
      const lease = await claimOne({ backend, queue });
      expect(lease.job).toMatchObject({ id: parent.id, attemptsMade: 1, children: parent.children });
      expect(lease.job.runAt).toBeLessThanOrEqual(Date.now());
      const results = new Map([a, b].map((child) => [child, child === a ? { n: 1 } : null]));
      expect(await children.results(parent)).toEqual(results);
      expect(await backend.runNow(asked)).toBe(false);
      await backend.fail({ lease, error: 'its own' });
      expect(await backend.runNow(asked)).toBe(false);
      expect(await backend.runNow(parent)).toBe(true);
      expect((await claimOne({ backend, queue })).job.id).toBe(parent.id);
      expect(await children.results(parent)).toEqual(results);
    });

    it('18b. fails a parent once, for a child it still waits for', async () => {
      const { children } = backend;
      if (!children) return;
      const queue = await makeQueue();
      const { parent, a, b } = newParent(queue);
      await backend.add(parent);
      const job = await backend.get(parent);
      if (!job) throw new Error('the parent is missing');
      const fail = (child: string, error = 'boom') => children.failParent({ parent: job, child, error });
      await children.record({ parent, child: a, result: 1 });
      expect(await fail(a)).toBe(false);
      expect(await fail('unknown')).toBe(false);
      expect(await fail(b)).toBe(true);
      expect(await fail(b, 'again')).toBe(false);
      expect(await backend.get(parent)).toMatchObject({
        state: 'failed',
        error: 'boom',
        runAt: parent.runAt,
      });
      expect(await backend.counts({ queue })).toMatchObject({ failed: 1, delayed: 0 });
      expect(await backend.runNow(parent)).toBe(false);

      await children.record({ parent, child: b, result: 2 });
      expect(await backend.runNow({ ...parent, afterChildren: true })).toBe(true);
      expect(await fail(b)).toBe(false);
      const lease = await claimOne({ backend, queue });
      expect(lease.job).toMatchObject({ attemptsMade: 1, stalledCount: 0 });
      expect(await children.results(parent)).toEqual(new Map(Object.entries({ [a]: 1, [b]: 2 })));
      expect(await backend.complete({ lease, result: 3 })).toBe(true);
    });

    it('18c. forgets the results together with the job', async () => {
      const { children } = backend;
      if (!children) return;
      const queue = await makeQueue();
      const { parent, a, b } = newParent(queue, { keepFailedMs: 200, keepCompletedMs: 0 });
      const record = (child: string) => children.record({ parent, child, result: child });
      const isNew = async () => {
        expect(await backend.add(parent)).toEqual({ id: parent.id, created: true });
        expect(await children.results(parent)).toEqual(new Map());
        expect(await backend.runNow({ ...parent, afterChildren: true })).toBe(false);
      };
      await isNew();
      await record(a);
      const job = await backend.get(parent);
      if (!job) throw new Error('the parent is missing');
      expect(await children.failParent({ parent: job, child: b, error: 'x' })).toBe(true);
      await waitUntilMissing(backend, parent);

      await isNew();
      await record(a);
      expect(await backend.remove(parent)).toBe(true);
      expect(await children.results(parent)).toEqual(new Map());

      await isNew();
      for (const child of [a, b]) await record(child);
      await backend.runNow({ ...parent, afterChildren: true });
      await backend.complete({ lease: await claimOne({ backend, queue }), result: null });
      expect(await backend.get(parent)).toBeNull();
      await isNew();
    });

    it('18d. runs a parent once when all its children finish at the same time', async () => {
      const { children } = backend;
      if (!children) return;
      const queue = await makeQueue();
      const names = Array.from({ length: 20 }, (_, index) => ({ queue, id: `${index}`, name: 'child' }));
      const parent = { ...newJob({ queue }), runAt: AFTER_CHILDREN, children: names };
      await backend.add(parent);
      await Promise.all(
        names.map(async (child, index) => {
          const from = (index % 2 === 0 && setup.otherProcess) || backend;
          await from.children?.record({ parent, child: refKey(child), result: index });
          await from.runNow({ ...parent, afterChildren: true });
        }),
      );
      await claimOne({ backend, queue });
      expect((await children.results(parent)).size).toBe(names.length);
      expect(await backend.claim({ queue, max: 10, leaseMs: LONG_LEASE })).toEqual([]);
    });
  });
}

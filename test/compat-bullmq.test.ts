import {
  Job as BullJob,
  Queue as BullQueue,
  QueueEvents as BullQueueEvents,
  Worker as BullWorker,
} from 'bullmq';
import { afterEach, beforeEach, describe, expect, expectTypeOf, it, vi } from 'vitest';
import { memoryBackend } from '../src/backends/memory.js';
import {
  FlowProducer,
  Job,
  Queue,
  QueueEvents,
  type QueueEventsOptions,
  type QueueOptions,
  UnrecoverableError,
  Worker,
  type WorkerOptions,
} from '../src/compat/bullmq/index.js';
import * as errors from '../src/errors.js';
import type { Kiq } from '../src/kiq.js';
import { advance, testKiq, until } from './helpers.js';

const NOW = 1_700_000_000_000;
const MISSING_KIQ = 'pass { kiq: createKiq({ backend }) }';
const unsupported = (option: string) =>
  expect.objectContaining({
    code: 'KIQ_UNSUPPORTED',
    message: `${option} is not supported by @vonsteer/kiq/bullmq`,
  });

let kiq: Kiq;
let queue: Queue;
const workers: { close(force?: boolean): Promise<void> }[] = [];

beforeEach(() => {
  vi.useFakeTimers({ now: NOW });
  kiq = testKiq();
  queue = new Queue('q', { kiq });
});
afterEach(async () => {
  const closed = Promise.all(workers.splice(0).map((worker) => worker.close(true)));
  await advance(0);
  await closed;
  await queue.close();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

function startWorker<D, R, N extends string>(
  processor: (job: Job<D, R, N>, token?: string, signal?: AbortSignal) => Promise<R>,
  opts: Partial<WorkerOptions> = {},
): Worker<D, R, N> {
  const worker = new Worker<D, R, N>('q', processor, { kiq, ...opts });
  workers.push(worker);
  return worker;
}

const numbersOf = (job: Job): number[] => [job.attemptsMade, job.attemptsStarted, job.stalledCounter];
const idsOf = (jobs: Job[]): string[] => jobs.map((job) => job.id);

describe('constructors', () => {
  it('ask for a kiq in place of a connection', () => {
    const none: Partial<QueueOptions> = {};
    const withConnection = { kiq, connection: { host: 'localhost' } };
    for (const Class of [Queue, Worker]) {
      expect(() => Reflect.construct(Class, ['q', async () => 1, none])).toThrow(MISSING_KIQ);
    }
    expect(() => Reflect.construct(Queue, ['q'])).toThrow(MISSING_KIQ);
    expect(() => new Queue('q', withConnection)).toThrow(MISSING_KIQ);
    expect(() => new Worker('q', async () => 1, withConnection)).toThrow(MISSING_KIQ);
  });

  it('check the queue name like BullMQ', () => {
    expect(() => new Queue('', { kiq })).toThrow('Queue name must be provided');
    expect(() => new Queue('a:b', { kiq })).toThrow('Queue name cannot contain :');
  });

  it('accept Redis settings that mean nothing here, and refuse the rest', () => {
    expect(() => new Queue('q', { kiq, prefix: 'p', skipVersionCheck: true })).not.toThrow();
    const telemetry = { kiq, telemetry: {} };
    expect(() => new Queue('q', telemetry)).toThrow(unsupported('telemetry'));
    const lifo = { kiq, defaultJobOptions: { attempts: 2, lifo: true } };
    expect(() => new Queue('q', lifo)).toThrow(unsupported('lifo'));
  });

  it('do not exist for FlowProducer', () => {
    expect(() => new FlowProducer({ kiq })).toThrow(unsupported('FlowProducer'));
  });
});

describe('Queue.add', () => {
  it('returns the job and stores it', async () => {
    const opts = {
      jobId: 'a',
      delay: 5_000,
      attempts: 3,
      backoff: 100,
      priority: 2,
      removeOnComplete: true,
      removeOnFail: { age: 60 },
    };
    const added = await queue.add('mail', { to: 'x' }, opts);
    const expected = {
      id: 'a',
      name: 'mail',
      data: { to: 'x' },
      queueName: 'q',
      timestamp: NOW,
      delay: 5_000,
      priority: 2,
      attemptsMade: 0,
      attemptsStarted: 0,
      stalledCounter: 0,
      returnvalue: null,
      opts: { ...opts, backoff: { type: 'fixed', delay: 100 } },
    };
    expect(added).toMatchObject(expected);
    expect(await queue.getJob('a')).toMatchObject(expected);
    expect(await kiq.get({ queue: 'q', id: 'a' })).toMatchObject({
      opts: { keepCompletedMs: 0, keepFailedMs: 60_000, backoff: { type: 'fixed', delay: 100 } },
    });
  });

  it('merges defaultJobOptions, where the options of the job win', async () => {
    const withDefaults = new Queue('q', { kiq, defaultJobOptions: { attempts: 5, priority: 3 } });
    const job = await withDefaults.add('a', 1, { attempts: 2 });
    expect(job.opts).toMatchObject({ attempts: 2, priority: 3 });
  });

  it('keeps the first job when an id is added twice', async () => {
    await queue.add('a', 1, { jobId: 'same' });
    expect((await queue.add('a', 2, { jobId: 'same' })).id).toBe('same');
    expect((await queue.getJob('same'))?.data).toBe(1);
  });

  it.each([{ id: 'x' }, { id: 'x', ttl: 5_000 }])('keeps the first job with %o', async (deduplication) => {
    const first = await queue.add('a', 1, { deduplication });
    expect((await queue.add('a', 2, { deduplication })).id).toBe(first.id);
    const stored = await queue.getJob(first.id);
    expect(stored).toMatchObject({ data: 1, deduplicationId: 'x', opts: { deduplication } });
    expect(await queue.count()).toBe(1);
  });

  it('checks the deduplication id like BullMQ', async () => {
    await expect(queue.add('a', 1, { deduplication: { id: '' } })).rejects.toThrow(
      'Deduplication id must be provided',
    );
  });

  it('stores missing data as an empty object', async () => {
    const { id } = await queue.add('a', undefined);
    expect((await queue.getJob(id))?.data).toEqual({});
  });

  it.each([false, {}])('uses the retention of kiq with removeOnComplete %j', async (keep) => {
    const { id } = await queue.add('a', 1, { removeOnComplete: keep });
    expect((await kiq.get({ queue: 'q', id }))?.opts).toEqual({ attempts: 1 });
  });

  it('keeps the newest finished jobs with removeOnComplete and removeOnFail as a count', async () => {
    const removes = { removeOnComplete: 100, removeOnFail: { age: 60, count: 5 } };
    const { id } = await queue.add('a', 1, removes);
    expect((await kiq.get({ queue: 'q', id }))?.opts).toEqual({
      attempts: 1,
      keepCompletedCount: 100,
      keepFailedMs: 60_000,
      keepFailedCount: 5,
    });
    expect((await queue.getJob(id))?.opts).toEqual({ attempts: 1, ...removes });
  });

  it.each<[string, Record<string, unknown>]>([
    ['lifo', { lifo: true }],
    ['deduplication.extend', { deduplication: { id: 'x', ttl: 5, extend: true } }],
    ['deduplication.replace', { deduplication: { id: 'x', replace: true } }],
    ['deduplication.keepLastIfActive', { deduplication: { id: 'x', keepLastIfActive: true } }],
    ['parent', { parent: { id: '1', queue: 'p' } }],
    ['repeat', { repeat: { every: 1 } }],
    ['keepLogs', { keepLogs: 1 }],
    ['sizeLimit', { sizeLimit: 1 }],
    ['stackTraceLimit', { stackTraceLimit: 1 }],
    ['timestamp', { timestamp: 1 }],
    ['failParentOnFailure', { failParentOnFailure: true }],
    ['typo', { typo: 1 }],
    ['the backoff type undefined', { backoff: { delay: 5 } }],
    ['backoff.options', { backoff: { type: 'bank', options: {} } }],
    ['removeOnFail.limit', { removeOnFail: { age: 1, limit: 1 } }],
  ])('refuses %s', async (option, opts) => {
    await expect(queue.add('a', 1, opts)).rejects.toEqual(unsupported(option));
    await expect(
      queue.addBulk([
        { name: 'a', data: 1 },
        { name: 'b', data: 2, opts },
      ]),
    ).rejects.toEqual(unsupported(option));
    expect(await queue.count()).toBe(0);
  });

  it('takes a jitter, and checks it like BullMQ', async () => {
    const backoff = { type: 'fixed', delay: 100, jitter: 0.5 } as const;
    const { id } = await queue.add('a', 1, { backoff });
    expect((await queue.getJob(id))?.opts.backoff).toEqual(backoff);
    await expect(queue.add('a', 1, { backoff: { ...backoff, jitter: 2 } })).rejects.toThrow(
      'Jitter should be between 0 and 1',
    );
  });

  it('checks the priority like BullMQ', async () => {
    await expect(queue.add('a', 1, { priority: 1.5 })).rejects.toThrow('Priority should not be float');
    await expect(queue.add('a', 1, { priority: 2 ** 21 })).rejects.toThrow('between 0 and 2097151');
  });

  it.each([
    ['12', 'Custom Id cannot be integers'],
    ['a:b', 'Custom Id cannot contain :'],
    ['a:b:c:d', 'Custom Id cannot contain :'],
    ['delayed', 'Custom Id cannot be a reserved name: delayed'],
    ['metrics:completed:data', 'Custom Id cannot be a reserved name: metrics:completed:data'],
    ['repeat:a:1', 'Custom Id cannot be a reserved name: repeat:a:1'],
  ])('refuses the job id %s like BullMQ', async (jobId, message) => {
    await expect(queue.add('a', 1, { jobId })).rejects.toThrow(message);
    await expect(
      queue.addBulk([
        { name: 'a', data: 1 },
        { name: 'b', data: 2, opts: { jobId } },
      ]),
    ).rejects.toThrow(message);
    expect(await queue.count()).toBe(0);
  });

  it.each(['a:b:c', '012', '1.5', 'repeat:a:1700000000000'])('accepts the job id %s', async (jobId) => {
    expect((await queue.add('a', 1, { jobId })).id).toBe(jobId);
  });

  it('makes up an id when jobId is empty', async () => {
    expect((await queue.add('a', 1, { jobId: '' })).id).not.toBe('');
  });

  it('adds jobs in bulk, in order', async () => {
    const jobs = await queue.addBulk([
      { name: 'a', data: 1 },
      { name: 'b', data: 2, opts: { delay: 10 } },
      { name: 'c', data: 3 },
    ]);
    expect(jobs.map((job) => job.name)).toEqual(['a', 'b', 'c']);
    expect((await queue.getWaiting()).map((job) => job.name)).toEqual(['a', 'c']);
  });
});

describe('Queue getters', () => {
  async function addMix(): Promise<void> {
    await queue.add('a', 1, { jobId: 'w1' });
    await queue.add('a', 1, { jobId: 'w2' });
    await queue.add('a', 1, { jobId: 'low', priority: 9 });
    await queue.add('a', 1, { jobId: 'high', priority: 1 });
    await queue.add('a', 1, { jobId: 'later', delay: 9_000 });
    await queue.add('a', 1, { jobId: 'soon', delay: 1_000 });
  }

  it('counts prioritized jobs apart from waiting ones', async () => {
    await addMix();
    expect(await queue.getJobCounts()).toEqual({
      active: 0,
      completed: 0,
      delayed: 2,
      failed: 0,
      prioritized: 2,
      waiting: 2,
      'waiting-children': 0,
    });
    expect(await queue.getJobCounts('wait', 'delayed')).toEqual({ wait: 2, delayed: 2 });
    expect(await queue.getJobCountByTypes('waiting', 'prioritized')).toBe(4);
    expect(await queue.count()).toBe(6);
  });

  it('lists jobs in the order of BullMQ', async () => {
    await addMix();
    expect(idsOf(await queue.getWaiting())).toEqual(['w1', 'w2']);
    expect(idsOf(await queue.getDelayed())).toEqual(['soon', 'later']);
    expect(idsOf(await queue.getJobs('prioritized', 0, -1, true))).toEqual(['high', 'low']);
    expect(idsOf(await queue.getJobs(['waiting', 'delayed']))).toEqual(['w2', 'w1', 'later', 'soon']);
    expect(idsOf(await queue.getJobs(['waiting', 'delayed'], 0, 0, true))).toEqual(['w1', 'soon']);
    expect(idsOf(await queue.getJobs(['wait', 'waiting'], 1, 5, true))).toEqual(['w2']);
    expect(await queue.getJobs()).toHaveLength(6);
  });

  it('lists the last finished job first', async () => {
    startWorker(async (job) => {
      if (job.name === 'bad') throw new Error('boom');
    });
    for (const [jobId, name] of [
      ['j1', 'good'],
      ['j2', 'bad'],
      ['j3', 'good'],
      ['j4', 'bad'],
    ] as const) {
      await queue.add(name, 1, { jobId });
      await advance(20);
    }
    expect(idsOf(await queue.getCompleted())).toEqual(['j3', 'j1']);
    expect(idsOf(await queue.getFailed())).toEqual(['j4', 'j2']);
    expect(idsOf(await queue.getCompleted(0, 0))).toEqual(['j3']);
  });

  it('refuses the job types that kiq does not have', async () => {
    await expect(Reflect.apply(queue.getJobCounts, queue, ['repeat'])).rejects.toEqual(
      unsupported('the job type repeat'),
    );
  });

  it('has a count for each type, and the state of a job by id', async () => {
    await addMix();
    expect(idsOf(await queue.getPrioritized())).toEqual(['high', 'low']);
    const counts = [
      ...[queue.getWaitingCount(), queue.getPrioritizedCount(), queue.getDelayedCount()],
      ...[queue.getActiveCount(), queue.getCompletedCount(), queue.getFailedCount()],
    ];
    expect(await Promise.all(counts)).toEqual([2, 2, 2, 0, 0, 0]);
    const states = ['w1', 'low', 'soon', 'nope'].map((id) => queue.getJobState(id));
    expect(await Promise.all(states)).toEqual(['waiting', 'prioritized', 'delayed', 'unknown']);
  });

  it('returns undefined for a job that does not exist', async () => {
    expect(await queue.getJob('nope')).toBeUndefined();
    expect(await Job.fromId(queue, 'nope')).toBeUndefined();
  });
});

describe('remove', () => {
  it('returns 1 for a removed or missing job and 0 for a running one', async () => {
    await queue.add('a', 1, { jobId: 'x' });
    expect(await queue.remove('x')).toBe(1);
    expect(await queue.remove('x')).toBe(1);
    const job = await queue.add('a', 1, { jobId: 'y' });
    startWorker(() => new Promise(() => {}));
    await advance(20);
    expect(await queue.remove('y')).toBe(0);
    await expect(job.remove()).rejects.toThrow('Job y could not be removed because it is locked');
  });

  it('refuses finished jobs, which kiq can not remove', async () => {
    const job = await queue.add('a', 1);
    startWorker(async () => 1);
    await advance(20);
    await expect(queue.remove(job.id)).rejects.toEqual(unsupported('remove() of a completed job'));
    await expect(job.remove()).rejects.toEqual(unsupported('remove() of a completed job'));
  });

  it('works from the job', async () => {
    const job = await queue.add('a', 1);
    await job.remove();
    expect(await job.getState()).toBe('unknown');
  });
});

describe('running jobs by hand', () => {
  it('retries a failed job with all its attempts', async () => {
    let runs = 0;
    startWorker(async () => {
      runs += 1;
      if (runs <= 3) throw new Error('boom');
    });
    const { id } = await queue.add('a', 1, { attempts: 2 });
    await advance(100);
    const failed = await queue.getJob(id);
    expect(failed).toMatchObject({ attemptsMade: 2, failedReason: 'boom' });
    await failed?.retry('failed', { resetAttemptsMade: true });
    expect(failed && numbersOf(failed)).toEqual([0, 0, 0]);
    expect(failed).not.toHaveProperty('failedReason');
    await advance(100);
    expect([runs, await failed?.getState()]).toEqual([4, 'completed']);
    await expect(failed?.retry('completed')).rejects.toEqual(unsupported('retry() of a completed job'));
  });

  it('says why a job can not be retried or promoted', async () => {
    const job = await queue.add('a', 1, { jobId: 'x' });
    await expect(job.retry()).rejects.toThrow('Job x is not in the failed state. reprocessJob');
    await expect(job.promote()).rejects.toThrow('Job x is not in the delayed state. promote');
    await job.remove();
    await expect(job.promote()).rejects.toThrow('Missing key for job x. promote');
  });

  it('promotes one delayed job, or all of them', async () => {
    const jobs = [];
    for (const jobId of ['x', 'y', 'z']) jobs.push(await queue.add('a', 1, { jobId, delay: 9_000 }));
    await jobs[0]?.promote();
    expect(jobs[0]?.delay).toBe(0);
    expect([await queue.getWaitingCount(), await queue.getDelayedCount()]).toEqual([1, 2]);
    await queue.promoteJobs({ count: 1 });
    expect([await queue.getWaitingCount(), await queue.getDelayedCount()]).toEqual([3, 0]);
  });

  it('retries all failed jobs', async () => {
    let broken = true;
    startWorker(async () => {
      if (broken) throw new Error('boom');
    });
    for (const name of ['a', 'b']) await queue.add(name, 1);
    await advance(100);
    broken = false;
    await queue.retryJobs({ count: 1 });
    await advance(100);
    expect(await queue.getJobCounts('completed', 'failed')).toEqual({ completed: 2, failed: 0 });
    await expect(queue.retryJobs({ state: 'completed' })).rejects.toEqual(
      unsupported('retryJobs of completed jobs'),
    );
  });
});

describe('Job state', () => {
  it('has the state names of BullMQ', async () => {
    const waiting = await queue.add('a', 1);
    const prioritized = await queue.add('a', 1, { priority: 1 });
    const delayed = await queue.add('a', 1, { delay: 1_000 });
    expect(await waiting.getState()).toBe('waiting');
    expect(await waiting.isWaiting()).toBe(true);
    expect(await waiting.isWaitingChildren()).toBe(false);
    expect(await prioritized.getState()).toBe('prioritized');
    expect(await prioritized.isWaiting()).toBe(false);
    expect(await delayed.isDelayed()).toBe(true);
    startWorker(async (job) => {
      expect(await job.isActive()).toBe(true);
      if (job.id === prioritized.id) throw new Error('boom');
    });
    await advance(20);
    expect(await waiting.isCompleted()).toBe(true);
    expect(await prioritized.isFailed()).toBe(true);
  });

  it('turns into JSON without the queue', async () => {
    const job = await queue.add('a', { x: 1 });
    expect(JSON.parse(JSON.stringify(job))).toMatchObject({ id: job.id, name: 'a', data: { x: 1 } });
    expect(job.toJSON()).not.toHaveProperty('kiq');
  });
});

describe('job schedulers', () => {
  it('adds the next job and runs it on time', async () => {
    const runs: unknown[] = [];
    const every = 60_000;
    const next = Math.ceil((NOW + 1) / every) * every;
    const first = await queue.upsertJobScheduler('report', { every }, { name: 'r', data: { x: 1 } });
    expect(first).toMatchObject({ name: 'r', data: { x: 1 }, delay: next - NOW });
    expect(await queue.getDelayed()).toHaveLength(1);
    startWorker(async (job) => void runs.push([job.name, job.data, Date.now() - next]));
    await advance(next - NOW + every + 100);
    expect(runs).toEqual([
      ['r', { x: 1 }, expect.any(Number)],
      ['r', { x: 1 }, expect.any(Number)],
    ]);
  });

  it('uses the scheduler id as the name, and an empty object as the data', async () => {
    const job = await queue.upsertJobScheduler('nightly', {
      pattern: '0 3 * * *',
      tz: 'America/Mexico_City',
    });
    expect(job).toMatchObject({ name: 'nightly', data: {} });
    expect(new Date(NOW + (job?.delay ?? 0)).toISOString()).toBe('2023-11-15T09:00:00.000Z');
  });

  it('replaces a scheduler with the same id, and keeps it when the new options are wrong', async () => {
    await queue.upsertJobScheduler('s', { every: 60_000 }, { data: 1 });
    await queue.upsertJobScheduler('s', { every: 90_000 }, { data: 2, opts: { attempts: 4 } });
    await expect(queue.upsertJobScheduler('s', { pattern: 'nonsense' })).rejects.toThrow();
    const jobs = await queue.getDelayed();
    expect(jobs.map((job) => [job.data, job.opts.attempts])).toEqual([[2, 4]]);
  });

  it('keeps the schedulers of two queues apart', async () => {
    const other = new Queue('other', { kiq });
    await queue.upsertJobScheduler('s', { every: 60_000 });
    await other.upsertJobScheduler('s', { every: 60_000 });
    expect(await queue.removeJobScheduler('s')).toBe(true);
    expect(await queue.removeJobScheduler('s')).toBe(false);
    expect([await queue.count(), await other.count()]).toEqual([0, 1]);
    await other.close();
  });

  it('starts the scheduler once and stops it on close', async () => {
    const start = vi.spyOn(kiq, 'startScheduler');
    const stop = vi.spyOn(kiq, 'stopScheduler');
    await queue.upsertJobScheduler('a', { every: 60_000 });
    await queue.upsertJobScheduler('b', { every: 60_000 });
    await queue.close();
    await queue.close();
    expect([start.mock.calls.length, stop.mock.calls.length]).toEqual([1, 1]);
  });

  it('resolves to nothing when the next job is too far away for the backend', async () => {
    const memory = memoryBackend();
    const capabilities = { ...memory.capabilities, maxDelayMs: 10_000 };
    const near = new Queue('q', { kiq: testKiq({ backend: { ...memory, capabilities } }) });
    expect(await near.upsertJobScheduler('s', { every: 86_400_000 })).toBeUndefined();
    await near.close();
  });

  it('rejects and schedules nothing when the first job can not be stored', async () => {
    const memory = memoryBackend();
    const add = vi.spyOn(memory, 'add').mockRejectedValue(new Error('connection lost'));
    const logger = { ...console, error: vi.fn() };
    const broken = new Queue('q', { kiq: testKiq({ backend: memory, logger }) });
    await expect(broken.upsertJobScheduler('s', { every: 60_000 })).rejects.toThrow('connection lost');
    await advance(5_000);
    expect(add).toHaveBeenCalledTimes(1);
    await broken.close();
  });

  it('refuses other repeat options', async () => {
    const limited = { every: 1_000, limit: 3 };
    await expect(queue.upsertJobScheduler('s', limited)).rejects.toEqual(unsupported('limit'));
    await expect(queue.upsertJobScheduler('s', { every: 1, pattern: '* * * * *' })).rejects.toThrow('Both');
    await expect(queue.upsertJobScheduler('s', {})).rejects.toThrow('Either');
  });
});

describe('Worker', () => {
  it('passes the job, a token and a signal to the processor', async () => {
    const calls: unknown[][] = [];
    const worker = startWorker(async (...args) => void calls.push(args));
    await queue.add('mail', { to: 'x' });
    await advance(20);
    expect(calls).toEqual([[expect.any(Job), expect.stringContaining(worker.id), expect.any(AbortSignal)]]);
  });

  it('emits active and completed with the numbers of BullMQ', async () => {
    const seen: unknown[] = [];
    const worker = startWorker<unknown, string, string>(async (job) => {
      seen.push(['processor', numbersOf(job), job.processedOn]);
      return 'done';
    });
    worker.on('active', (job, prev) => seen.push(['active', numbersOf(job), prev]));
    worker.on('completed', (job, result, prev) => {
      seen.push(['completed', numbersOf(job), result, prev, job.returnvalue, job.finishedOn]);
    });
    const { id } = await queue.add('a', 1);
    await advance(20);
    const at = expect.any(Number);
    expect(seen).toEqual([
      ['active', [0, 1, 0], 'waiting'],
      ['processor', [0, 1, 0], at],
      ['completed', [1, 1, 0], 'done', 'active', 'done', at],
    ]);
    const stored = await queue.getJob(id);
    expect(stored).toMatchObject({ attemptsMade: 1, attemptsStarted: 1, returnvalue: 'done' });
    expect(stored).toMatchObject({ processedOn: at, finishedOn: at });
  });

  it('hands the same job object to the processor and the listeners', async () => {
    const seen = new Set<unknown>();
    const worker = startWorker(async (job) => void seen.add(job));
    worker.on('active', (job) => seen.add(job));
    worker.on('completed', (job) => seen.add(job));
    await queue.add('a', 1);
    await advance(20);
    expect(seen.size).toBe(1);
  });

  it('asks the backoffStrategy about custom types only', async () => {
    const seen: unknown[] = [];
    const backoffStrategy = async (attemptsMade: number, type: string, error: Error, job: Job) => {
      seen.push([attemptsMade, type, error.message, job.data]);
      return attemptsMade === 1 ? 1_000 : -1;
    };
    const fail = async () => {
      throw new Error('boom');
    };
    const worker = startWorker(fail, { settings: { backoffStrategy } });
    const delays: number[] = [];
    worker.on('failed', (job) => delays.push(job.delay));
    const backoff = { type: 'bank', delay: 5 };
    const custom = await queue.add('a', 'custom', { attempts: 5, backoff });
    expect(custom.opts.backoff).toEqual(backoff);
    await advance(400);
    const waiting = await queue.getJob(custom.id);
    expect(waiting?.opts.backoff).toEqual(backoff);
    expect(waiting?.delay).toBeGreaterThan(0);
    expect(waiting?.delay).toBeLessThanOrEqual(600);
    await advance(2_000);
    expect(delays).toEqual([1_000, 0]);
    expect(seen).toEqual([
      [1, 'bank', 'boom', 'custom'],
      [2, 'bank', 'boom', 'custom'],
    ]);
    expect(await queue.getJob(custom.id)).toMatchObject({ attemptsMade: 2, failedReason: 'boom' });
    await queue.add('a', 'fixed', { attempts: 2, backoff: 100 });
    await advance(1_000);
    expect(seen).toHaveLength(2);
  });

  it('emits failed on every attempt, with attemptsMade as in BullMQ', async () => {
    const seen: unknown[] = [];
    const worker = startWorker(async (job) => {
      seen.push(['processor', job.attemptsMade, job.delay]);
      throw new Error(`boom ${job.attemptsMade}`);
    });
    worker.on('failed', (job, error, prev) => {
      seen.push(['failed', job.attemptsMade, error.message, prev, job.delay, job.finishedOn !== undefined]);
    });
    const { id } = await queue.add('a', 1, { attempts: 3, backoff: { type: 'exponential', delay: 1_000 } });
    await advance(500);
    expect(await queue.getJob(id)).toMatchObject({
      attemptsMade: 1,
      attemptsStarted: 1,
      failedReason: 'boom 0',
      delay: 1_000,
    });
    await advance(4_000);
    expect(seen).toEqual([
      ['processor', 0, 0],
      ['failed', 1, 'boom 0', 'active', 1_000, false],
      ['processor', 1, 0],
      ['failed', 2, 'boom 1', 'active', 2_000, false],
      ['processor', 2, 0],
      ['failed', 3, 'boom 2', 'active', 0, true],
    ]);
    expect(await queue.getJob(id)).toMatchObject({
      attemptsMade: 3,
      attemptsStarted: 3,
      failedReason: 'boom 2',
      returnvalue: null,
    });
  });

  it('fails at once on UnrecoverableError', async () => {
    expect(UnrecoverableError).toBe(errors.UnrecoverableError);
    startWorker(async () => {
      throw new UnrecoverableError('no');
    });
    const job = await queue.add('a', 1, { attempts: 5 });
    await advance(20);
    expect(await queue.getJob(job.id)).toMatchObject({ attemptsMade: 1, failedReason: 'no' });
    expect(await job.isFailed()).toBe(true);
  });

  it('counts a stall as started but not as made', async () => {
    const memory = memoryBackend();
    kiq = testKiq({ backend: memory });
    queue = new Queue('q', { kiq });
    const { id } = await queue.add('a', 1);
    await memory.claim({ queue: 'q', max: 1, leaseMs: 100 });
    await advance(200);
    const seen: unknown[] = [];
    const worker = startWorker(async (job) => void seen.push(numbersOf(job)));
    worker.on('stalled', (jobId, prev) => seen.push([jobId, prev]));
    await advance(20);
    expect(seen).toEqual([
      [id, 'active'],
      [0, 2, 1],
    ]);
    expect(await queue.getJob(id)).toMatchObject({ attemptsMade: 1, attemptsStarted: 2, stalledCounter: 1 });
  });

  it('fails a job that stalled more than maxStalledCount', async () => {
    const memory = memoryBackend();
    kiq = testKiq({ backend: memory });
    queue = new Queue('q', { kiq });
    await queue.add('a', 1, { attempts: 3 });
    await memory.claim({ queue: 'q', max: 1, leaseMs: 100 });
    await advance(200);
    const seen: unknown[] = [];
    const processor = vi.fn(async () => {});
    const worker = startWorker(processor, { maxStalledCount: 0 });
    worker.on('active', (job) => seen.push(['active', numbersOf(job)]));
    worker.on('failed', (job, error) => seen.push(['failed', numbersOf(job), error.message]));
    await advance(20);
    expect(processor).not.toHaveBeenCalled();
    expect(seen).toEqual([
      ['active', [0, 2, 1]],
      ['failed', [1, 2, 1], 'job stalled more than allowable limit'],
    ]);
  });

  it('forgets finished jobs at once with removeOnComplete', async () => {
    startWorker(async () => 1);
    const { id } = await queue.add('a', 1, { removeOnComplete: true });
    await advance(20);
    expect(await queue.getJob(id)).toBeUndefined();
  });

  it('runs one job at a time by default, and as many as concurrency allows', async () => {
    const peakWith = async (opts: Partial<WorkerOptions>): Promise<number> => {
      let running = 0;
      let peak = 0;
      const worker = startWorker(async () => {
        running += 1;
        peak = Math.max(peak, running);
        await new Promise((resolve) => setTimeout(resolve, 50));
        running -= 1;
      }, opts);
      await queue.addBulk([1, 2, 3, 4].map((data) => ({ name: 'a', data })));
      await advance(500);
      await worker.close();
      return peak;
    };
    expect(await peakWith({})).toBe(1);
    expect(await peakWith({ concurrency: 3 })).toBe(3);
  });

  it('maps limiter and lockDuration', async () => {
    const worker = vi.spyOn(kiq, 'worker');
    const startedAt: number[] = [];
    startWorker(async () => void startedAt.push(Date.now()), {
      limiter: { max: 1, duration: 1_000 },
      lockDuration: 5_000,
    });
    expect(worker).toHaveBeenCalledWith(expect.objectContaining({ leaseMs: 5_000, maxStalledCount: 1 }));
    await queue.addBulk([1, 2].map((data) => ({ name: 'a', data })));
    await advance(1_500);
    const [first = 0, second = 0] = startedAt;
    expect(second - first).toBeGreaterThanOrEqual(1_000);
  });

  it('waits for run() when autorun is false', async () => {
    const worker = startWorker(async () => 1, { autorun: false });
    const job = await queue.add('a', 1);
    await advance(100);
    expect([worker.isRunning(), await job.getState()]).toEqual([false, 'waiting']);
    const run = worker.run();
    await expect(worker.run()).rejects.toThrow('Worker is already running.');
    await advance(100);
    expect([worker.isRunning(), await job.getState()]).toEqual([true, 'completed']);
    await worker.close();
    await run;
    expect(worker.isRunning()).toBe(false);
  });

  it('emits ready, closing and closed, and lets running jobs finish', async () => {
    const events: string[] = [];
    const worker = startWorker(() => new Promise((resolve) => setTimeout(resolve, 60_000, 'slow')));
    worker.on('ready', () => events.push('ready'));
    worker.on('closing', (message) => events.push(message));
    worker.on('completed', () => events.push('completed'));
    worker.on('closed', () => events.push('closed'));
    await worker.waitUntilReady();
    await queue.waitUntilReady();
    await queue.add('a', 1);
    await advance(100);
    const closed = worker.close();
    expect(worker.isRunning()).toBe(true);
    await advance(60_000);
    await closed;
    expect(events).toEqual(['ready', 'closing queue', 'completed', 'closed']);
  });

  it('gives running jobs back on close(true)', async () => {
    const signals: (AbortSignal | undefined)[] = [];
    const worker = startWorker((_job, _token, signal) => {
      signals.push(signal);
      return new Promise(() => {});
    });
    const job = await queue.add('a', 1);
    await advance(20);
    const closed = worker.close(true);
    await advance(0);
    await closed;
    expect(signals.map((signal) => signal?.aborted)).toEqual([true]);
    expect(await job.getState()).toBe('waiting');
  });

  it('turns a listener that throws into an error event', async () => {
    const seen: string[] = [];
    const worker = startWorker(async () => 1);
    worker.on('active', () => {
      throw new Error('bad listener');
    });
    worker.on('error', (error) => seen.push(error.message));
    const job = await queue.add('a', 1);
    await advance(20);
    expect(seen).toEqual(['bad listener']);
    expect(await job.isCompleted()).toBe(true);
  });

  it('logs an error that nobody listens to, and does not crash', async () => {
    const log = vi.spyOn(console, 'error').mockImplementation(() => {});
    const memory = memoryBackend();
    vi.spyOn(memory, 'claim').mockRejectedValueOnce(new Error('connection lost'));
    kiq = testKiq({ backend: memory });
    queue = new Queue('q', { kiq });
    startWorker(async () => 1);
    const job = await queue.add('a', 1);
    await advance(50);
    expect(log).toHaveBeenCalledWith(expect.objectContaining({ message: 'connection lost' }));
    expect(await job.isCompleted()).toBe(true);
  });

  it('exposes its name, options and concurrency', () => {
    const worker = startWorker(async () => 1, { concurrency: 7 });
    expect(worker).toMatchObject({ name: 'q', concurrency: 7, opts: { concurrency: 7, autorun: true } });
    expect(() => {
      worker.concurrency = 2;
    }).toThrow(unsupported('changing concurrency'));
  });

  it('accepts the Redis settings that mean nothing here', () => {
    const redis = { stalledInterval: 1, drainDelay: 1, lockRenewTime: 1, skipStalledCheck: true };
    expect(() => startWorker(async () => 1, { ...redis, prefix: 'p', skipVersionCheck: true })).not.toThrow();
  });

  it.each<[string, Record<string, unknown>]>([
    ['useWorkerThreads', { useWorkerThreads: true }],
    ['settings.typo', { settings: { typo: 1 } }],
    ['telemetry', { telemetry: {} }],
    ['metrics', { metrics: {} }],
    ['removeOnComplete', { removeOnComplete: { count: 1 } }],
    ['removeOnFail', { removeOnFail: { count: 1 } }],
    ['maxStartedAttempts', { maxStartedAttempts: 1 }],
    ['limiter.groupKey', { limiter: { max: 1, duration: 1, groupKey: 'x' } }],
  ])('refuses the option %s', (option, opts) => {
    expect(() => new Worker('q', async () => 1, { kiq, ...opts })).toThrow(unsupported(option));
  });

  it('refuses sandboxed and missing processors, and wrong limits', () => {
    const build = (processor: unknown) => () => Reflect.construct(Worker, ['q', processor, { kiq }]);
    expect(build('./processor.js')).toThrow(unsupported('a sandboxed processor'));
    expect(build(new URL('file:///processor.js'))).toThrow(unsupported('a sandboxed processor'));
    expect(build(null)).toThrow(unsupported('a worker without a processor'));
    expect(build(undefined)).toThrow(unsupported('a worker without a processor'));
    expect(() => startWorker(async () => 1, { concurrency: 0 })).toThrow('concurrency must be');
    expect(() => startWorker(async () => 1, { maxStalledCount: -1 })).toThrow('maxStalledCount must be');
  });

  it.each(['drained', 'lockRenewalFailed'])('refuses listeners for %s', (event) => {
    const worker = startWorker(async () => 1);
    for (const method of ['on', 'once', 'addListener', 'prependListener'] as const) {
      expect(() => Reflect.apply(worker[method], worker, [event, () => {}])).toThrow(
        unsupported(`the ${event} event`),
      );
    }
  });
});

describe('QueueEvents', () => {
  it('hears what workers in other processes do', async () => {
    const backend = memoryBackend();
    const events = new QueueEvents('q', { kiq: testKiq({ backend, events: true }) });
    const heard: unknown[] = [];
    for (const type of ['active', 'progress', 'completed', 'failed', 'stalled'] as const) {
      events.on(type, (args: object) => heard.push({ type, ...args }));
    }
    await events.waitUntilReady();
    const workerKiq = testKiq({ backend, events: true });
    startWorker(
      async (job) => {
        if (job.name === 'bad') throw new Error('boom');
        await job.updateProgress(50);
      },
      { kiq: workerKiq },
    );
    const jobs = new Queue('q', { kiq: workerKiq });
    await jobs.add('good', 1, { jobId: 'a' });
    await jobs.add('bad', 1, { jobId: 'b', attempts: 2 });
    await advance(100);
    const message = JSON.stringify({ type: 'stalled', id: 'c', queue: 'q', name: 'x' });
    await backend.events?.publish({ queue: 'q', message });
    await events.close();
    expect(heard).toEqual([
      { type: 'active', jobId: 'a', prev: 'waiting' },
      { type: 'progress', jobId: 'a' },
      { type: 'completed', jobId: 'a', prev: 'active' },
      { type: 'active', jobId: 'b', prev: 'waiting' },
      { type: 'active', jobId: 'b', prev: 'waiting' },
      { type: 'failed', jobId: 'b', failedReason: 'boom', prev: 'active' },
      { type: 'stalled', jobId: 'c' },
    ]);
  });

  it('needs a kiq with events, and refuses what it does not have', () => {
    const none: Partial<QueueEventsOptions> = {};
    expect(() => Reflect.construct(QueueEvents, ['q', none])).toThrow(MISSING_KIQ);
    expect(() => new QueueEvents('q', { kiq })).toThrow('need createKiq({ events: true })');
    const withEvents = testKiq({ events: true });
    const fromStart = { kiq: withEvents, lastEventId: '0' };
    expect(() => new QueueEvents('q', fromStart)).toThrow(unsupported('lastEventId'));
    const events = new QueueEvents('q', { kiq: withEvents, blockingTimeout: 1, prefix: 'p' });
    expect(() => Reflect.apply(events.on, events, ['added', () => {}])).toThrow(
      unsupported('the added event'),
    );
    expect(() => events.run()).toThrow(unsupported('run'));
  });

  it('reports errors to its listeners, or to the console', async () => {
    const backend = memoryBackend();
    const events = new QueueEvents('q', { kiq: testKiq({ backend, events: true }) });
    const log = vi.spyOn(console, 'error').mockImplementation(() => {});
    const heard: string[] = [];
    await backend.events?.publish({ queue: 'q', message: 'nope' });
    events.on('error', (error) => heard.push(error.message));
    await backend.events?.publish({ queue: 'q', message: 'nope' });
    expect(log).toHaveBeenCalledTimes(1);
    expect(heard).toEqual(['stored JSON does not parse']);
  });
});

describe('methods that kiq does not have', () => {
  const PRIVATE = new Set([
    ...['constructor', 'emit', 'on', 'off', 'once', 'createBackend', 'base64Name', 'clientName'],
    ...['checkConnectionError', 'recordJobAddedMetric', 'addJob', 'commandByType', 'sanitizeJobTypes'],
    ...['baseGetClients', 'parseClientList', 'createLockManager', 'createSandbox', 'callProcessJob'],
    ...['createJob', 'waitForRateLimit', 'mainLoop', '_getNextJob', 'isRateLimited', 'moveToActive'],
    ...['waitForJob', 'getBlockTimeout', 'getRateLimitDelay', 'updateDelays', 'nextJobFromJobData'],
    ...['getUnrecoverableErrorMessage', 'handleCompleted', 'handleFailed', 'stalledChecker'],
    ...['whenCurrentJobsFinished', 'retryIfFailed', 'moveStalledJobsToWait', 'moveLimitedBackToWait'],
    ...['shouldRetryJob', 'getSpanOperation', 'recordJobMetrics', 'isInState', 'validateOptions'],
    ...['updateStacktrace', 'setSpanJobAttributes', 'consumeEvents'],
  ]);

  function publicMethods(prototype: object): string[] {
    const names: string[] = [];
    let level: object | null = prototype;
    while (level && Object.hasOwn(level, 'constructor') && level.constructor.name !== 'EventEmitter') {
      const descriptors = Object.entries(Object.getOwnPropertyDescriptors(level));
      names.push(...descriptors.filter(([, { value }]) => typeof value === 'function').map(([name]) => name));
      level = Object.getPrototypeOf(level);
      if (level === Object.prototype) break;
    }
    return names.filter((name) => !PRIVATE.has(name));
  }

  it('exist for everything BullMQ has', async () => {
    const targets = [
      [BullQueue.prototype, queue],
      [BullWorker.prototype, startWorker(async () => 1)],
      [BullJob.prototype, await queue.add('a', 1)],
      [BullQueueEvents.prototype, new QueueEvents('q', { kiq: testKiq({ events: true }) })],
    ] as const;
    for (const [theirs, ours] of targets) {
      const missing = publicMethods(theirs).filter((name) => typeof Reflect.get(ours, name) !== 'function');
      expect(missing).toEqual([]);
    }
  });

  it('throw an error with the name of the method', async () => {
    const job = await queue.add('a', 1);
    const worker = startWorker(async () => 1);
    expect(() => queue.obliterate({ force: true })).toThrow(unsupported('obliterate'));
    expect(() => queue.setGlobalConcurrency(1)).toThrow(unsupported('setGlobalConcurrency'));
    expect(() => worker.rateLimit(1)).toThrow(unsupported('rateLimit'));
    expect(() => Worker.RateLimitError()).toThrow(unsupported('RateLimitError'));
    expect(() => job.waitUntilFinished()).toThrow(unsupported('waitUntilFinished'));
    expect(() => job.addJob()).toThrow(unsupported('addJob'));
    expect(() => Job.create()).toThrow(unsupported('create'));
  });
});

it('has the generic parameters of BullMQ', () => {
  const typed = new Queue<{ to: string }, number, 'mail'>('typed', { kiq });
  expectTypeOf(typed.add).parameter(0).toEqualTypeOf<'mail'>();
  expectTypeOf(typed.add).parameter(1).toEqualTypeOf<{ to: string }>();
  expectTypeOf(typed.getJob).returns.resolves.toEqualTypeOf<
    Job<{ to: string }, number, 'mail'> | undefined
  >();
  const worker = new Worker('typed', async (job: Job<{ to: string }>) => job.data.to.length, { kiq });
  workers.push(worker);
  worker.on('completed', (job, result) => {
    expectTypeOf(job.data).toEqualTypeOf<{ to: string }>();
    expectTypeOf(result).toEqualTypeOf<number>();
  });
});

it('lists active jobs in the order they started', async () => {
  startWorker(() => new Promise(() => {}), { concurrency: 2 });
  await queue.add('a', 1, { jobId: 'first' });
  await advance(100);
  await queue.add('a', 1, { jobId: 'second' });
  await advance(100);
  expect(idsOf(await queue.getJobs(['active'], 0, -1, true))).toEqual(['first', 'second']);
  expect(idsOf(await queue.getActive())).toEqual(['first', 'second']);
});

it('keeps the insertion order of jobs with the same priority', async () => {
  await queue.add('a', 1, { jobId: 'first', priority: 2 });
  await queue.add('a', 1, { jobId: 'second', priority: 2 });
  expect(idsOf(await queue.getJobs(['prioritized'], 0, -1, true))).toEqual(['first', 'second']);
});

it('does not run after it was closed', async () => {
  const worker = startWorker(async () => 1, { autorun: false });
  await worker.close();
  await worker.run();
  expect(worker.isRunning()).toBe(false);
});

it('keeps the progress and new data of a job for its next attempt', async () => {
  const kiq = testKiq();
  const queue = new Queue('q', { kiq });
  const seen: unknown[] = [];
  const events: unknown[] = [];
  const worker = new Worker(
    'q',
    async (job) => {
      seen.push([job.data, job.progress]);
      await job.updateData({ page: job.data.page + 1 });
      await job.updateProgress(50);
      seen.push([job.data, job.progress]);
      if (job.attemptsMade === 0) throw new Error('boom');
    },
    { kiq },
  );
  worker.on('progress', (job, progress) => events.push([job.id, progress]));
  const added = await queue.add('a', { page: 1 }, { attempts: 2 });
  await advance(1_000);
  expect(seen).toEqual([
    [{ page: 1 }, 0],
    [{ page: 2 }, 50],
    [{ page: 2 }, 50],
    [{ page: 3 }, 50],
  ]);
  expect(events).toEqual([
    [added.id, 50],
    [added.id, 50],
  ]);
  expect(await queue.getJob(added.id)).toMatchObject({ data: { page: 3 }, progress: 50 });
  const option = 'updateProgress outside the processor of the job';
  await expect(added.updateProgress(1)).rejects.toEqual(unsupported(option));
  await worker.close();
});

it('pauses and resumes a worker', async () => {
  const steps: string[] = [];
  const worker = startWorker(async () => {
    steps.push('start');
    await until(500);
    steps.push('end');
  });
  worker.on('paused', () => steps.push('paused'));
  worker.on('resumed', () => steps.push('resumed'));
  await queue.add('a', 1);
  await advance(100);
  const paused = worker.pause();
  await advance(1_000);
  await paused;
  await worker.pause();
  await queue.add('a', 2);
  await advance(1_000);
  expect(worker.isPaused()).toBe(true);
  expect(steps).toEqual(['start', 'end', 'paused']);
  await worker.resume();
  await worker.resume();
  await advance(100);
  expect(worker.isPaused()).toBe(false);
  expect(steps.slice(3)).toEqual(['resumed', 'start']);
  await worker.pause(true);
  expect(steps.at(-1)).toBe('paused');
});

it('starts a worker without autorun on resume', async () => {
  const worker = startWorker(async () => 'done', { autorun: false });
  const { id } = await queue.add('a', 1);
  await worker.resume();
  await advance(100);
  expect(worker.isRunning()).toBe(true);
  expect(await (await queue.getJob(String(id)))?.isCompleted()).toBe(true);
});

it('pauses and resumes a queue for every worker', async () => {
  const seen: unknown[] = [];
  const events: string[] = [];
  queue.on('paused', () => events.push('paused'));
  queue.on('resumed', () => events.push('resumed'));
  startWorker(async (job) => seen.push(job.data));
  await advance(10);
  await queue.pause();
  expect(await queue.isPaused()).toBe(true);
  await queue.add('a', 1);
  await advance(1_000);
  expect(seen).toEqual([]);
  await queue.resume();
  expect(await queue.isPaused()).toBe(false);
  await advance(100);
  expect(seen).toEqual([1]);
  expect(events).toEqual(['paused', 'resumed']);
});

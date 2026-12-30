import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { memoryBackend } from '../src/backends/memory.js';
import DefaultQueue, {
  type AddArgs,
  type DoneCallback,
  type Job,
  type JobOptions,
  Queue,
  type QueueOptions,
} from '../src/compat/bull/index.js';
import { KiqUnsupportedError } from '../src/errors.js';
import type { Kiq } from '../src/kiq.js';
import type { Backend } from '../src/types.js';
import { newJob } from './conformance.js';
import { advance, testKiq, until } from './helpers.js';

const NOW = 1_700_000_000_000;
const HOUR = 3_600_000;

beforeEach(() => void vi.useFakeTimers({ now: NOW }));
afterEach(() => void vi.useRealTimers());

function createQueue<T = unknown>(options: Partial<QueueOptions> = {}): { kiq: Kiq; queue: Queue<T> } {
  const kiq = options.kiq ?? testKiq();
  return { kiq, queue: new Queue<T>('mail', { kiq, ...options }) };
}

function limitedBackend(capabilities: Partial<Backend['capabilities']>): Backend {
  const memory = memoryBackend();
  return { ...memory, capabilities: { ...memory.capabilities, ...capabilities } };
}

const ids = (jobs: Job[]): string[] => jobs.map(({ id }) => id);
const boom = async (): Promise<never> => {
  throw new Error('boom');
};

describe('new Queue', () => {
  it('is both the default and a named export', () => {
    expect(DefaultQueue).toBe(Queue);
  });

  it.each([
    [undefined],
    ['redis://localhost:6379'],
    [{ redis: { port: 6379 } }],
    [{ createClient: () => {} }],
  ])('says how to pass a kiq when it gets %j', (options) => {
    expect(() => Reflect.construct(Queue, ['mail', options])).toThrow('pass { kiq: createKiq({ backend }) }');
  });

  it.each([
    ['redis', { redis: {} }],
    ['metrics', { metrics: {} }],
    ['limiter.groupKey', { limiter: { max: 1, duration: 1, groupKey: 'x' } }],
    ['limiter.bounceBack', { limiter: { max: 1, duration: 1, bounceBack: true } }],
    ['settings.typo', { settings: { typo: 1 } }],
    ['lifo', { defaultJobOptions: { lifo: true } }],
    ['repeat.limit', { defaultJobOptions: { repeat: { every: 1, limit: 1 } } }],
  ])('refuses %s', (option, options) => {
    const create = () => Reflect.construct(Queue, ['mail', { kiq: testKiq(), ...options }]);
    expect(create).toThrow(new KiqUnsupportedError({ option, by: '@vonsteer/kiq/bull' }));
  });

  it('accepts the settings that kiq has no use for', () => {
    const settings = {
      stalledInterval: 1,
      guardInterval: 1,
      retryProcessDelay: 1,
      drainDelay: 1,
      lockRenewTime: 1,
    };
    expect(createQueue({ prefix: 'bull', settings }).queue.name).toBe('mail');
  });

  it('needs both limiter fields', () => {
    expect(() => createQueue({ limiter: { max: 1, duration: 0 } })).toThrow(TypeError);
  });

  it('limits the rate of the whole queue', async () => {
    const { queue } = createQueue({ limiter: { max: 2, duration: 1_000 } });
    const startedAt: number[] = [];
    void queue.process(5, async () => void startedAt.push(Math.floor((Date.now() - NOW) / 1_000)));
    await queue.addBulk([1, 2, 3, 4, 5].map((data) => ({ data })));
    await advance(3_000);
    expect(startedAt).toEqual([0, 0, 1, 1, 2]);
    await queue.close();
  });
});

describe('add', () => {
  it('returns a job with the fields Bull gives a new job', async () => {
    const { queue } = createQueue();
    const data = { to: 'a' };
    const job = await queue.add(data);
    expect(job).toMatchObject({
      name: '__default__',
      data,
      attemptsMade: 0,
      timestamp: NOW,
      delay: 0,
      returnvalue: null,
      opts: { attempts: 1, delay: 0 },
    });
    expect([job.queue, job.processedOn, job.finishedOn, job.failedReason]).toEqual([
      queue,
      undefined,
      undefined,
      undefined,
    ]);
    expect(await queue.getJob(job.id)).toMatchObject({ id: job.id, data });
    expect(JSON.parse(JSON.stringify(job))).toMatchObject({ id: job.id, data, finishedOn: null });
  });

  it('converts every option and shows it back under the name Bull uses', async () => {
    const { queue, kiq } = createQueue({ defaultJobOptions: { attempts: 5, timeout: 9 } });
    const opts: JobOptions = {
      delay: 1_000,
      attempts: 3,
      backoff: 500,
      jobId: 7,
      priority: 2,
      removeOnComplete: true,
      removeOnFail: true,
    };
    const added = await queue.add('welcome', { to: 'a' }, opts);
    const shown = { ...opts, jobId: '7', backoff: { type: 'fixed', delay: 500 }, timeout: 9 };
    expect(added).toMatchObject({ id: '7', name: 'welcome', delay: 1_000, opts: shown });
    expect((await queue.getJob(7))?.opts).toEqual(shown);
    expect((await kiq.get({ queue: 'mail', id: '7' }))?.opts).toEqual({
      jobId: '7',
      delay: 1_000,
      attempts: 3,
      priority: 2,
      timeoutMs: 9,
      backoff: { type: 'fixed', delay: 500 },
      keepCompletedMs: 0,
      keepFailedMs: 0,
    });
    await expect(queue.add('again', {}, added.opts)).resolves.toMatchObject({ id: '7' });
    expect(await queue.count()).toBe(1);
  });

  it.each<[string, object]>([
    ['lifo', { lifo: true }],
    ['preventParsingData', { preventParsingData: true }],
    ['stackTraceLimit', { stackTraceLimit: 1 }],
    ['debounce', { debounce: { id: 'x' } }],
    ['typo', { typo: 1 }],
    ['removeOnComplete.limit', { removeOnComplete: { age: 1, limit: 1 } }],
    ['removeOnFail.limit', { removeOnFail: { limit: 1 } }],
    ['backoff.type undefined', { backoff: { delay: 5 } }],
    ['backoff.jitter', { backoff: { type: 'bank', jitter: 1 } }],
    ['backoff.options', { backoff: { type: 'fixed', options: {} } }],
    ['priority 2097152 (outside 1 to 2097151)', { priority: 2_097_152 }],
    ['repeat.limit', { repeat: { every: 1_000, limit: 3 } }],
    ['repeat.endDate', { repeat: { cron: '* * * * *', endDate: 1 } }],
    ['repeat.startDate', { repeat: { cron: '* * * * *', startDate: 1 } }],
  ])('refuses %s and adds nothing', async (option, opts) => {
    const { queue } = createQueue();
    await expect(queue.add({}, opts)).rejects.toThrow(
      new KiqUnsupportedError({ option, by: '@vonsteer/kiq/bull' }),
    );
    await expect(queue.addBulk([{ data: 1 }, { data: 2, opts }])).rejects.toThrow(KiqUnsupportedError);
    expect(await queue.count()).toBe(0);
  });

  it('refuses a number that is not one', async () => {
    const { queue } = createQueue();
    await expect(queue.add({}, { removeOnFail: { age: Number.NaN } })).rejects.toThrow(TypeError);
    await expect(queue.add({}, { delay: Number.NaN })).rejects.toThrow(TypeError);
  });

  it('runs jobs by priority, then those without one, in the order getWaiting shows', async () => {
    const { queue } = createQueue();
    const ran: string[] = [];
    await queue.addBulk([
      { data: 1, opts: { jobId: 'none' } },
      { data: 1, opts: { jobId: 'zero', priority: 0 } },
      { data: 1, opts: { jobId: 'low', priority: 10 } },
      { data: 1, opts: { jobId: 'high', priority: 1 } },
    ]);
    const expected = ['high', 'low', 'none', 'zero'];
    expect(ids(await queue.getWaiting())).toEqual(expected);
    void queue.process(async (job) => void ran.push(job.id));
    await advance(100);
    expect(ran).toEqual(expected);
    await queue.close();
  });

  it('works without priorities on a backend that has none', async () => {
    const { queue } = createQueue({ kiq: testKiq({ backend: limitedBackend({ priority: false }) }) });
    expect(await queue.add('a', 1)).toMatchObject({ name: 'a' });
    await expect(queue.add('a', 1, { priority: 1 })).rejects.toThrow('priority');
    expect(await queue.count()).toBe(1);
  });

  it('emits waiting for a job that can run now', async () => {
    const { queue } = createQueue();
    const waiting: string[] = [];
    queue.on('waiting', (id) => waiting.push(id));
    await queue.add({}, { jobId: 'now' });
    await queue.add({}, { jobId: 'later', delay: 10 });
    expect(waiting).toEqual(['now']);
  });
});

describe('repeat', () => {
  const every = { every: 10_000 };

  it('runs on schedule without a worker in the process that adds it', async () => {
    const backend = memoryBackend();
    const producer = createQueue({ kiq: testKiq({ backend }) }).queue;
    const consumer = createQueue({ kiq: testKiq({ backend }) }).queue;
    const ran: unknown[] = [];
    void consumer.process('tick', async (job) => void ran.push(job.data));
    const job = await producer.add('tick', { n: 1 }, { repeat: every });
    expect(job).toMatchObject({ name: 'tick', delay: 10_000 });
    expect(ids(await producer.getDelayed())).toEqual([job.id]);
    await advance(30_500);
    expect(ran).toEqual([{ n: 1 }, { n: 1 }, { n: 1 }]);
    await producer.close();
    await advance(60_000);
    expect(ran).toHaveLength(4);
    await consumer.close();
  });

  it('shares slots between processes, and keeps other names, job ids and timings apart', async () => {
    const backend = memoryBackend();
    const queues = [1, 2].map(() => createQueue({ kiq: testKiq({ backend }) }).queue);
    for (const queue of queues) {
      await queue.add({}, { repeat: every });
      await queue.add('other', {}, { repeat: every });
      await queue.add({}, { repeat: every, jobId: 'x' });
      await queue.add({}, { repeat: { every: 20_000 } });
      await queue.add({}, { repeat: { cron: '0 0 * * *', tz: 'America/Mexico_City' } });
    }
    await advance(1);
    expect(await queues[0]?.getDelayedCount()).toBe(5);
    await Promise.all(queues.map((queue) => queue.close()));
  });

  it('removes the next job with removeRepeatable', async () => {
    const { queue } = createQueue();
    await queue.add({}, { repeat: every });
    await queue.add('named', {}, { repeat: every, jobId: 5 });
    await advance(1);
    await queue.removeRepeatable('named', { ...every, jobId: 5 });
    expect((await queue.getDelayed()).map(({ name }) => name)).toEqual(['__default__']);
    await queue.removeRepeatable(every);
    await advance(30_000);
    expect(await queue.count()).toBe(0);
    await queue.close();
  });

  it('lists repeats by their next run, and removes one by its key', async () => {
    const { queue } = createQueue();
    await queue.add('fast', {}, { repeat: every, jobId: 5 });
    await queue.add('daily', {}, { repeat: { cron: '0 12 * * *', tz: 'UTC' } });
    await queue.add('yearly', {}, { repeat: { cron: '0 0 1 6 *' } });
    const fast = { name: 'fast', id: '5', endDate: null, tz: null, cron: null, every: 10_000 };
    const daily = { name: 'daily', id: null, endDate: null, tz: 'UTC', cron: '0 12 * * *', every: null };
    const yearly = { name: 'yearly', tz: null, cron: '0 0 1 6 *' };
    expect(await queue.getRepeatableJobs(0, -1, true)).toMatchObject([
      { ...fast, next: Date.now() + 10_000 },
      { ...daily, next: Date.parse('2023-11-15T12:00:00Z') },
      yearly,
    ]);
    expect(await queue.getRepeatableJobs()).toMatchObject([yearly, daily, fast]);
    expect(await queue.getRepeatableJobs(1, 1)).toMatchObject([daily]);
    for (const { key, name } of await queue.getRepeatableJobs()) {
      if (name === 'fast') await queue.removeRepeatableByKey(key);
    }
    expect(await queue.getRepeatableCount()).toBe(2);
    expect((await queue.getDelayed()).map(({ name }) => name)).not.toContain('fast');
    await queue.removeRepeatableByKey('unknown');
    await queue.close();
  });

  it('shows the repeat in the options of each scheduled job', async () => {
    const { queue } = createQueue();
    const seen: unknown[] = [];
    void queue.process(async (job) => void seen.push(job.opts.repeat));
    const job = await queue.add({}, { repeat: every });
    expect(job.opts.repeat).toEqual(every);
    await queue.add({});
    await advance(20_500);
    expect(seen).toEqual([undefined, every, every]);
    await queue.close();
  });

  it('resolves when the first slot is further away than the backend can delay', async () => {
    const backend = limitedBackend({ maxDelayMs: 4 * HOUR });
    const { queue } = createQueue({ kiq: testKiq({ backend }) });
    const job = await queue.add({}, { repeat: { cron: '0 12 * * *', tz: 'UTC' } });
    expect(job.delay).toBeGreaterThan(4 * HOUR);
    expect(await queue.count()).toBe(0);
    await advance(job.delay - HOUR);
    expect(ids(await queue.getDelayed())).toEqual([job.id]);
    await queue.close();
  });

  it('refuses a repeat without a valid timing', async () => {
    const { queue } = createQueue();
    await expect(queue.add({}, { repeat: { cron: 'nope' } })).rejects.toThrow();
    await expect(queue.add({}, { repeat: { every: -1 } })).rejects.toThrow(RangeError);
    await expect(queue.add({}, { repeat: { cron: '* * * * *', ...every } })).rejects.toThrow('Both .cron');
    expect(await queue.count()).toBe(0);
  });
});

describe('process', () => {
  it('picks the handler by name, then *, and fails with the message of Bull without either', async () => {
    const { queue } = createQueue();
    const ran: string[] = [];
    void queue.process('a', async () => void ran.push('a'));
    void queue.process(async () => void ran.push('default'));
    const missing = await queue.add('b', {});
    await queue.add('a', {});
    await queue.add({});
    await advance(100);
    expect(ran).toEqual(['a', 'default']);
    expect(await queue.getJob(missing.id)).toMatchObject({
      failedReason: 'Missing process handler for job type b',
      attemptsMade: 1,
    });
    void queue.process('*', async () => void ran.push('*'));
    await queue.add('b', {});
    await advance(100);
    expect(ran).toEqual(['a', 'default', '*']);
    await queue.close();
  });

  it('adds up the concurrency of every call, and 0 only registers the handler', async () => {
    const { queue } = createQueue();
    let running = 0;
    let peak = 0;
    const work = async (): Promise<void> => {
      running += 1;
      peak = Math.max(peak, running);
      await until(100);
      running -= 1;
    };
    void queue.process('a', 2, work);
    void queue.process('b', 3, work);
    void queue.process('c', 0, work);
    void queue.process(work);
    await queue.addBulk(Array.from({ length: 20 }, () => ({ name: 'c', data: 1 })));
    await advance(1_000);
    expect(peak).toBe(6);
    expect(await queue.getCompletedCount()).toBe(20);
    await queue.close();
  });

  it('supports handlers that call done, with the queue as this', async () => {
    const { queue } = createQueue<{ fail: boolean }>();
    let self: unknown;
    void queue.process(function (this: unknown, job: Job<{ fail: boolean }>, done: DoneCallback) {
      self = this;
      setTimeout(() => (job.data.fail ? done(new Error('boom')) : done(null, 'ok')), 50);
    });
    const good = await queue.add({ fail: false });
    const bad = await queue.add({ fail: true });
    await advance(200);
    expect(await queue.getJob(good.id)).toMatchObject({ returnvalue: 'ok' });
    expect(await queue.getJob(bad.id)).toMatchObject({ failedReason: 'boom' });
    expect(self).toBe(queue);
    await queue.close();
  });

  it('refuses processor files, duplicates, missing handlers and fractions', async () => {
    const { queue } = createQueue();
    expect(() => Reflect.apply(queue.process, queue, ['/processor.js'])).toThrow(KiqUnsupportedError);
    expect(() => Reflect.apply(queue.process, queue, ['a', undefined])).toThrow(
      'Cannot set an undefined handler',
    );
    void queue.process('a', boom);
    expect(() => queue.process('a', boom)).toThrow('Cannot define the same handler twice a');
    await expect(queue.process('b', 1.5, boom)).rejects.toThrow('Cannot set Float as concurrency');
    await queue.close();
  });

  it('fails a job that runs over its timeout with the error of Bull', async () => {
    const { queue } = createQueue();
    const errors: string[] = [];
    queue.on('failed', (_, error) => errors.push(String(error)));
    void queue.process(() => until(1_000));
    const { id } = await queue.add({}, { timeout: 100, attempts: 2 });
    await advance(300);
    const message = 'Promise timed out after 100 milliseconds';
    expect(errors).toEqual([`TimeoutError: ${message}`, `TimeoutError: ${message}`]);
    expect(await queue.getJob(id)).toMatchObject({ failedReason: message, attemptsMade: 2 });
    await queue.close();
  });

  it('gives the job lockDuration before another worker can take it', async () => {
    const backend = memoryBackend();
    const claim = vi.spyOn(backend, 'claim');
    const { queue } = createQueue({ kiq: testKiq({ backend }), settings: { lockDuration: 1_234 } });
    void queue.process(boom);
    await advance(1);
    expect(claim).toHaveBeenCalledWith(expect.objectContaining({ leaseMs: 1_234 }));
    await queue.close();
  });
});

describe('attemptsMade and events', () => {
  it('counts failed attempts the way Bull does', async () => {
    const { queue } = createQueue();
    const seen: string[] = [];
    queue.on('active', (job) => seen.push(`active ${job.attemptsMade}`));
    queue.on('failed', (job, error) => {
      seen.push(`failed ${job.attemptsMade} ${error.message} ${job.finishedOn !== undefined}`);
    });
    queue.on('completed', (job, result) => seen.push(`completed ${job.attemptsMade} ${result}`));
    void queue.process(async (job) => {
      seen.push(`run ${job.attemptsMade} ${job.failedReason}`);
      if (job.attemptsMade < 2) throw new Error('boom');
      return 'ok';
    });
    const { id } = await queue.add({}, { attempts: 3, backoff: 100 });
    await advance(50);
    expect(await queue.getJob(id)).toMatchObject({ attemptsMade: 1, failedReason: 'boom' });
    await advance(500);
    expect(seen).toEqual([
      'run 0 undefined',
      'active 0',
      'failed 1 boom false',
      'run 1 boom',
      'active 1',
      'failed 2 boom false',
      'run 2 boom',
      'active 2',
      'completed 2 ok',
    ]);
    expect(await queue.getJob(id)).toMatchObject({ attemptsMade: 2, returnvalue: 'ok' });
    await queue.close();
  });

  it('counts every attempt of a job that fails for good', async () => {
    const { queue } = createQueue();
    const attempts: number[] = [];
    queue.on('failed', (job) => attempts.push(job.attemptsMade));
    void queue.process(boom);
    const { id } = await queue.add({}, { attempts: 2 });
    await advance(100);
    expect(attempts).toEqual([1, 2]);
    expect(await queue.getJob(id)).toMatchObject({ attemptsMade: 2, failedReason: 'boom' });
    await queue.close();
  });

  it('passes the same job to the handler and the listeners', async () => {
    const { queue } = createQueue();
    const jobs: Job[] = [];
    let promise: unknown;
    queue.on('active', (job, jobPromise) => {
      jobs.push(job);
      promise = jobPromise;
    });
    queue.on('completed', (job) => jobs.push(job));
    void queue.process(async (job) => {
      jobs.push(job);
      return { sent: true };
    });
    await queue.add({});
    await advance(100);
    expect(new Set(jobs).size).toBe(1);
    expect(jobs).toHaveLength(3);
    expect(jobs[0]).toMatchObject({
      returnvalue: { sent: true },
      processedOn: NOW,
      finishedOn: NOW,
    });
    await expect(promise).resolves.toEqual({ sent: true });
    await queue.close();
  });

  it('runs a stalled job again without using an attempt, and fails it when it stalls twice', async () => {
    const backend = memoryBackend();
    const { queue } = createQueue({ kiq: testKiq({ backend }) });
    const crash = () => backend.claim({ queue: 'mail', max: 1, leaseMs: 100 });
    const seen: string[] = [];
    queue.on('stalled', (job) => seen.push(`stalled ${job.id} ${job.attemptsMade}`));
    queue.on('failed', (job, error) => seen.push(`failed ${job.id} ${job.attemptsMade} ${error.message}`));
    queue.on('completed', (job) => seen.push(`completed ${job.id} ${job.attemptsMade}`));
    await queue.add({}, { jobId: 'twice' });
    await crash();
    await advance(100);
    await crash();
    await queue.add({}, { jobId: 'once' });
    await crash();
    expect(await queue.getJob('twice')).toMatchObject({ attemptsMade: 0 });
    void queue.process(async () => {});
    await advance(200);
    expect(seen.sort()).toEqual([
      'completed once 0',
      'failed twice 0 job stalled more than allowable limit',
      'stalled once 0',
    ]);
    expect(await queue.getJob('twice')).toMatchObject({ attemptsMade: 0 });
    expect(await queue.getJob('once')).toMatchObject({ attemptsMade: 0 });
    await queue.close();
  });

  it('sends the error of a listener to error, and still finishes the job', async () => {
    const { queue } = createQueue();
    const errors: string[] = [];
    queue.on('error', (error) => errors.push(error.message));
    queue.on('active', () => {
      throw new Error('bad listener');
    });
    void queue.process(async () => 'ok');
    const job = await queue.add({});
    await advance(100);
    expect(errors).toEqual(['bad listener']);
    expect(await job.isCompleted()).toBe(true);
    await queue.close();
  });

  it('reports backend errors as error', async () => {
    const backend = memoryBackend();
    vi.spyOn(backend, 'claim').mockRejectedValueOnce(new Error('down'));
    const { queue } = createQueue({ kiq: testKiq({ backend }) });
    const errors: string[] = [];
    queue.on('error', (error) => errors.push(error.message));
    void queue.process(boom);
    await advance(100);
    expect(errors).toEqual(['down']);
    await queue.close();
  });

  it('hears global events from other processes', async () => {
    const backend = memoryBackend();
    const { queue } = createQueue({ kiq: testKiq({ backend, events: true }) });
    const other = createQueue({ kiq: testKiq({ backend, events: true }) }).queue;
    const heard: unknown[] = [];
    queue.on('global:active', (...args) => heard.push(['active', ...args]));
    queue.on('global:progress', (...args) => heard.push(['progress', ...args]));
    queue.on('global:completed', (...args) => heard.push(['completed', ...args]));
    queue.on('global:failed', (...args) => heard.push(['failed', ...args]));
    queue.on('global:stalled', (...args) => heard.push(['stalled', ...args]));
    queue.on('error', ({ message }) => heard.push(['error', message]));
    await queue.isReady();
    void other.process(async (job) => {
      if (job.id === 'b') throw new Error('boom');
      await job.progress(50);
    });
    await other.add({}, { jobId: 'a' });
    await other.add({}, { jobId: 'b', attempts: 2 });
    await advance(100);
    const stalled = JSON.stringify({ type: 'stalled', id: 'c', queue: 'mail', name: 'x' });
    await backend.events?.publish({ queue: 'mail', message: stalled });
    await backend.events?.publish({ queue: 'mail', message: 'nope' });
    await other.close();
    await queue.close();
    expect(heard).toEqual([
      ['active', 'a', 'waiting'],
      ['progress', 'a'],
      ['completed', 'a', undefined, 'active'],
      ['active', 'b', 'waiting'],
      ['active', 'b', 'waiting'],
      ['failed', 'b', 'boom', 'active'],
      ['stalled', 'c'],
      ['error', 'stored JSON does not parse'],
    ]);
  });

  it('needs a kiq with events for global events', () => {
    const { queue } = createQueue();
    expect(() => queue.on('global:completed', () => {})).toThrow('need createKiq({ events: true })');
  });

  it.each(['global:waiting', 'global:drained', 'drained', 'cleaned', 'removed', 'duplicated'])(
    'refuses listeners for %s',
    (event) => {
      const { queue } = createQueue();
      const expected = new KiqUnsupportedError({ option: `on('${event}')`, by: '@vonsteer/kiq/bull' });
      for (const method of [queue.on, queue.once, queue.addListener]) {
        expect(() => Reflect.apply(method, queue, [event, () => {}])).toThrow(expected);
      }
    },
  );
});

describe('Job', () => {
  it('tells its state, and is stuck when it does not exist', async () => {
    const { queue } = createQueue();
    const good = await queue.add({});
    const bad = await queue.add('bad', {});
    const delayed = await queue.add({}, { delay: 5_000 });
    expect([await good.isWaiting(), await good.isActive()]).toEqual([true, false]);
    void queue.process(() => until(100));
    void queue.process('bad', boom);
    await advance(50);
    expect(await good.getState()).toBe('active');
    expect(await good.isActive()).toBe(true);
    await advance(200);
    expect([await good.getState(), await bad.getState(), await delayed.getState()]).toEqual([
      'completed',
      'failed',
      'delayed',
    ]);
    expect([await bad.isFailed(), await delayed.isDelayed(), await good.isPaused()]).toEqual([
      true,
      true,
      false,
    ]);
    await delayed.remove();
    expect(await delayed.isStuck()).toBe(true);
    expect(await queue.getJob(delayed.id)).toBeNull();
    await queue.close();
  });

  it('refuses to remove a running job', async () => {
    const { queue } = createQueue();
    void queue.process(() => until(100));
    const job = await queue.add({});
    await advance(50);
    await expect(job.remove()).rejects.toThrow(`Could not remove job ${job.id}`);
    await advance(100);
    await queue.close();
  });

  it('waits for the result for as long as it takes', async () => {
    const { queue } = createQueue();
    void queue.process(async () => {
      await until(60_000);
      return 42;
    });
    void queue.process('bad', boom);
    const results = Promise.allSettled([
      (await queue.add({})).finished(),
      (await queue.add('bad', {})).finished(),
    ]);
    await advance(62_000);
    expect(await results).toMatchObject([{ value: 42 }, { reason: { message: 'boom' } }]);
    await queue.close();
  });

  it('stops waiting for the result when the queue closes', async () => {
    const { queue } = createQueue();
    const finished = expect((await queue.add({})).finished()).rejects.toThrow('closing queue');
    await queue.close();
    await advance(5_000);
    await finished;
  });
});

describe('reading jobs', () => {
  async function finishedJobs(): Promise<Queue> {
    const { queue } = createQueue();
    void queue.process(async (job) => {
      await until(10);
      if (String(job.id).startsWith('bad')) throw new Error('boom');
    });
    for (const jobId of ['a', 'bad1', 'b', 'bad2', 'c']) await queue.add({}, { jobId });
    await advance(200);
    await queue.close();
    return queue;
  }

  it('lists finished jobs newest first', async () => {
    const queue = await finishedJobs();
    expect(ids(await queue.getCompleted())).toEqual(['c', 'b', 'a']);
    expect(ids(await queue.getFailed())).toEqual(['bad2', 'bad1']);
    expect(ids(await queue.getJobs(['completed', 'failed'], 0, 0))).toEqual(['c', 'bad2']);
    expect(ids(await queue.getJobs('completed', 0, -1, true))).toEqual(['a', 'b', 'c']);
    expect(ids(await queue.getJobs([]))).toEqual(['c', 'b', 'a', 'bad2', 'bad1']);
  });

  it.each([
    [0, 1, ['a', 'b']],
    [1, 1, ['b']],
    [1, undefined, ['b', 'c', 'd']],
    [-2, -1, ['c', 'd']],
    [0, -2, ['a', 'b', 'c']],
    [0, -9, []],
    [-9, 0, ['a']],
    [3, 1, []],
    [9, 12, []],
  ])('takes the range %s to %s like Redis', async (start, end, expected) => {
    const { queue } = createQueue();
    for (const jobId of ['a', 'b', 'c', 'd']) await queue.add({}, { jobId });
    expect(ids(await queue.getWaiting(start, end))).toEqual(expected);
  });

  it('lists delayed jobs by the time they run', async () => {
    const { queue } = createQueue();
    await queue.add({}, { jobId: 'late', delay: 2_000 });
    await queue.add({}, { jobId: 'soon', delay: 1_000 });
    expect(ids(await queue.getDelayed())).toEqual(['soon', 'late']);
    expect(ids(await queue.getJobs('delayed'))).toEqual(['late', 'soon']);
  });

  it('counts jobs', async () => {
    const queue = await finishedJobs();
    await queue.add({});
    await queue.add({}, { delay: 1_000 });
    expect(await queue.getJobCounts()).toEqual({
      waiting: 1,
      active: 0,
      completed: 3,
      failed: 2,
      delayed: 1,
      paused: 0,
    });
    expect(
      await Promise.all([
        queue.count(),
        queue.getWaitingCount(),
        queue.getActiveCount(),
        queue.getDelayedCount(),
        queue.getCompletedCount(),
        queue.getFailedCount(),
        queue.getPausedCount(),
        queue.getJobCountByTypes(['completed', 'failed']),
        queue.getJobCountByTypes('completed', 'wait'),
      ]),
    ).toEqual([2, 1, 0, 1, 3, 2, 0, 5, 4]);
    await expect(Reflect.apply(queue.getJobs, queue, ['nope'])).rejects.toThrow(KiqUnsupportedError);
  });

  it('forgets a job with removeOnComplete', async () => {
    const { queue } = createQueue();
    void queue.process(async () => 'ok');
    const { id } = await queue.add({}, { removeOnComplete: true });
    await advance(100);
    expect(await queue.getJob(id)).toBeNull();
    await queue.close();
  });
});

describe('removeOnComplete and removeOnFail', () => {
  type Remove = JobOptions['removeOnComplete'];

  it.each<[Remove, { ms?: number; count?: number }, Remove]>([
    [true, { ms: 0 }, true],
    [0, { ms: 0 }, true],
    [{ count: 0 }, { ms: 0 }, true],
    [{ age: 0, count: 5 }, { ms: 0, count: 5 }, true],
    [
      { age: 60, count: 5 },
      { ms: 60_000, count: 5 },
      { age: 60, count: 5 },
    ],
    [{ age: 60 }, { ms: 60_000 }, { age: 60 }],
    [{ count: 5 }, { count: 5 }, 5],
    [100, { count: 100 }, 100],
    [-1, {}, undefined],
    [false, {}, undefined],
  ])('takes %j', async (keep, { ms, count }, shown) => {
    const { queue, kiq } = createQueue({ defaultJobOptions: { removeOnComplete: keep } });
    const { id, opts } = await queue.add({}, { removeOnFail: keep });
    const stored = (await kiq.get({ queue: 'mail', id }))?.opts;
    expect([stored?.keepCompletedMs, stored?.keepFailedMs]).toEqual([ms, ms]);
    expect([stored?.keepCompletedCount, stored?.keepFailedCount]).toEqual([count, count]);
    expect([opts.removeOnComplete, opts.removeOnFail]).toEqual([shown, shown]);
  });

  it('ignores a count that the backend cannot follow', async () => {
    const queue = new Queue('mail', { kiq: testKiq({ backend: limitedBackend({ keepCounts: false }) }) });
    const { opts } = await queue.add({}, { removeOnComplete: 100, removeOnFail: { age: 60, count: 5 } });
    expect(opts).toMatchObject({ removeOnComplete: undefined, removeOnFail: { age: 60 } });
  });
});

describe('close', () => {
  it('waits for the running job, then resolves process', async () => {
    const { queue } = createQueue();
    const processing = queue.process(() => until(60_000));
    const job = await queue.add({});
    await advance(10);
    const closing = queue.close();
    expect(queue.close()).toBe(closing);
    await advance(60_000);
    await Promise.all([closing, processing]);
    expect(await job.getState()).toBe('completed');
  });

  it('gives the running job back with doNotWaitJobs', async () => {
    const { queue } = createQueue();
    void queue.process(() => until(60_000));
    const job = await queue.add({});
    await advance(10);
    const closing = queue.close(true);
    await advance(1);
    await closing;
    expect(await job.getState()).toBe('waiting');
    expect(await queue.getJob(job.id)).toMatchObject({ attemptsMade: 0 });
  });

  it('starts no worker when it closes in the same tick', async () => {
    const { queue } = createQueue();
    const processing = queue.process(boom);
    await queue.close();
    await processing;
    const job = await queue.add({});
    await advance(100);
    expect(await job.isWaiting()).toBe(true);
  });
});

describe('a running job', () => {
  it('keeps its progress and new data for the next attempt', async () => {
    const { queue } = createQueue<{ page: number }>();
    const seen: unknown[] = [];
    const events: unknown[] = [];
    queue.on('progress', (job, progress) => events.push([job.id, progress]));
    void queue.process(async (job) => {
      seen.push([job.data, job.progress()]);
      await job.update({ page: job.data.page + 1 });
      await job.progress({ done: [job.attemptsMade] });
      seen.push([job.data, job.progress()]);
      if (job.attemptsMade === 0) throw new Error('boom');
    });
    const { id } = await queue.add({ page: 1 }, { attempts: 2 });
    await advance(1_000);
    expect(seen).toEqual([
      [{ page: 1 }, 0],
      [{ page: 2 }, { done: [0] }],
      [{ page: 2 }, { done: [0] }],
      [{ page: 3 }, { done: [1] }],
    ]);
    expect(events).toEqual([
      [id, { done: [0] }],
      [id, { done: [1] }],
    ]);
    const stored = await queue.getJob(id);
    expect(stored?.data).toEqual({ page: 3 });
    expect(stored?.toJSON()).toMatchObject({ progress: { done: [1] } });
    await queue.close();
  });

  it('is not retried once it is discarded', async () => {
    const { queue } = createQueue();
    const discarded: boolean[] = [];
    void queue.process(async (job) => {
      discarded.push(job.isDiscarded());
      await job.discard();
      discarded.push(job.isDiscarded());
      throw new Error('boom');
    });
    const { id } = await queue.add({}, { attempts: 5 });
    await advance(1_000);
    expect(discarded).toEqual([false, true]);
    expect(await queue.getJob(id)).toMatchObject({ failedReason: 'boom', attemptsMade: 1 });
    expect(await queue.getFailedCount()).toBe(1);
    await queue.close();
  });

  it('can only be changed by its own processor', async () => {
    const { queue } = createQueue();
    const job = await queue.add({});
    const refused = (method: string) =>
      new KiqUnsupportedError({
        option: `job.${method} outside the processor of the job`,
        by: '@vonsteer/kiq/bull',
      });
    await expect(job.update({})).rejects.toEqual(refused('update'));
    await expect(job.progress(1)).rejects.toEqual(refused('progress'));
    await expect(job.discard()).rejects.toEqual(refused('discard'));
    expect(job.progress()).toBe(0);
  });
});

describe('pause and resume', () => {
  it('pauses this queue object, waits for its running jobs, and stays paused for new processors', async () => {
    const { queue } = createQueue();
    const steps: string[] = [];
    queue.on('paused', () => steps.push('paused'));
    queue.on('resumed', () => steps.push('resumed'));
    void queue.process('a', async () => {
      steps.push('start');
      await until(500);
      steps.push('end');
    });
    await queue.add('a', {});
    await advance(100);
    const paused = queue.pause(true);
    await advance(1_000);
    await paused;
    void queue.process('b', async () => void steps.push('b'));
    await queue.add('b', {});
    await advance(1_000);
    expect(steps).toEqual(['start', 'end', 'paused']);
    expect([await queue.isPaused(true), await queue.isPaused()]).toEqual([true, false]);
    await queue.resume(true);
    await advance(100);
    expect(steps.slice(3)).toEqual(['resumed', 'b']);
    expect(await queue.isPaused(true)).toBe(false);
    await queue.close();
  });

  it('does not wait for running jobs when asked not to', async () => {
    const { queue } = createQueue();
    void queue.process(() => until(500));
    const { id } = await queue.add({});
    await advance(100);
    await queue.pause(true, true);
    expect(await (await queue.getJob(id))?.isActive()).toBe(true);
    await advance(500);
    await queue.close();
  });

  it('pauses the queue for everyone', async () => {
    const { queue, kiq } = createQueue();
    const seen: unknown[] = [];
    void queue.process(async (job) => void seen.push(job.data));
    await advance(10);
    await queue.pause();
    expect([await queue.isPaused(), await queue.isPaused(true)]).toEqual([true, false]);
    expect(await kiq.pausedQueues()).toEqual([queue.name]);
    await queue.add(['job']);
    await advance(1_000);
    expect(seen).toEqual([]);
    await queue.resume();
    await advance(100);
    expect(seen).toEqual([['job']]);
    await queue.close();
  });
});

describe('running jobs by hand', () => {
  it('retries a failed job with all its attempts', async () => {
    const { queue } = createQueue();
    let runs = 0;
    void queue.process(async () => {
      runs += 1;
      if (runs <= 3) throw new Error('boom');
      return 'ok';
    });
    const { id } = await queue.add({}, { attempts: 2 });
    await advance(100);
    const failed = await queue.getJob(id);
    expect(failed).toMatchObject({ attemptsMade: 2, failedReason: 'boom' });
    await failed?.retry();
    expect(failed).toMatchObject({ attemptsMade: 0, failedReason: undefined, finishedOn: undefined });
    await advance(100);
    expect([runs, await failed?.getState()]).toEqual([4, 'completed']);
    await queue.close();
  });

  it('says why a job can not be retried or promoted', async () => {
    const { queue } = createQueue();
    const job = await queue.add({});
    const notFailed = "Couldn't retry job: The job has been already retried or has not failed";
    await expect(queue.retryJob(job)).rejects.toThrow(notFailed);
    await expect(job.promote()).rejects.toThrow(`Job ${job.id} is not in a delayed state`);
    void queue.process(() => new Promise(() => {}));
    await advance(100);
    await expect(job.retry()).rejects.toThrow("Couldn't retry job: The job is locked");
    const removed = await queue.add({}, { delay: HOUR });
    await removed.remove();
    await expect(removed.retry()).rejects.toThrow("Couldn't retry job: The job doesn't exist");
    const closed = queue.close(true);
    await advance(0);
    await closed;
  });

  it('promotes a delayed job', async () => {
    const { queue } = createQueue();
    const job = await queue.add({}, { delay: HOUR });
    await job.promote();
    expect(await job.getState()).toBe('waiting');
  });

  it('retries all failed jobs', async () => {
    const { queue } = createQueue();
    let broken = true;
    void queue.process(10, async () => {
      if (broken) throw new Error('boom');
    });
    await queue.addBulk(Array.from({ length: 120 }, () => ({ data: {} })));
    await advance(2_000);
    expect(await queue.getFailedCount()).toBe(120);
    broken = false;
    await queue.retryJobs({ count: 10 });
    await advance(2_000);
    expect(await queue.getCompletedCount()).toBe(120);
    await queue.close();
  });
});

describe('what kiq does not do', () => {
  it.each([
    'empty',
    'clean',
    'obliterate',
    'removeJobs',
    'getJobLogs',
    'getMetrics',
    'getWorkers',
    'getNextJob',
    'getCountsPerPriority',
    'whenCurrentJobsFinished',
    'multi',
    'toKey',
  ] as const)('queue.%s throws', (method) => {
    const { queue } = createQueue();
    expect(() => queue[method]()).toThrow(
      new KiqUnsupportedError({ option: method, by: '@vonsteer/kiq/bull' }),
    );
  });

  it.each([
    'log',
    'moveToCompleted',
    'moveToFailed',
    'lockKey',
    'takeLock',
    'releaseLock',
    'extendLock',
  ] as const)('job.%s throws', async (method) => {
    const job = await createQueue().queue.add({});
    const expected = new KiqUnsupportedError({ option: `job.${method}`, by: '@vonsteer/kiq/bull' });
    expect(() => job[method]()).toThrow(expected);
  });

  it('throws for the properties it cannot fill', async () => {
    const { queue } = createQueue();
    const job = await queue.add({});
    expect(() => queue.client).toThrow(KiqUnsupportedError);
    expect(() => job.stacktrace).toThrow(KiqUnsupportedError);
    expect(await queue.isReady()).toBe(queue);
    expect(await queue.isPaused()).toBe(false);
  });

  it('has every method of the real Bull', async () => {
    const { default: Bull } = await import('bull');
    const internal =
      /^_|^(getRanges|moveToActive|moveUnlockedJobsToWait|nextJobFromJobData|processJobs?|run|setHandler|start|startMoveUnlockedJobsToWait|updateDelayTimer)$/;
    const methods = Object.keys(Bull.prototype).filter((name) => !internal.test(name));
    const { queue } = createQueue();
    expect(methods.filter((name) => !(name in queue))).toEqual([]);
  });
});

it('keeps the payload type', async () => {
  const { queue } = createQueue<{ to: string }>();
  void queue.process(async (job) => job.data.to.length);
  const args: AddArgs<{ to: string }> = [{ to: 'abc' }];
  const job = await queue.add(...args);
  await advance(10);
  expect((await queue.getJob(job.id))?.returnvalue).toBe(3);
  await queue.close();
});

it.each([
  ['fixed', [0, 1, 2]],
  ['exponential', [0, 1, 4]],
] as const)('waits between attempts like Bull with a %s backoff', async (type, seconds) => {
  const { queue } = createQueue();
  const failedAt: number[] = [];
  queue.on('failed', () => failedAt.push(Date.now() - NOW));
  void queue.process(boom);
  await queue.add({}, { attempts: 3, backoff: { type, delay: 1_000 } });
  await advance(6_000);
  const [first = 0] = failedAt;
  expect(failedAt.map((at) => Math.round((at - first) / 1_000))).toEqual(seconds);
  await queue.close();
});

it('logs an error listener that throws', async () => {
  const log = vi.spyOn(console, 'error').mockImplementation(() => {});
  const { queue } = createQueue();
  queue.on('error', () => {
    throw new Error('bad listener');
  });
  await expect(queue.process(1.5, async () => {})).rejects.toThrow('Float');
  expect(log).toHaveBeenCalledWith(expect.objectContaining({ message: 'bad listener' }));
  log.mockRestore();
  await queue.close();
});

it('lists active jobs in the order they started', async () => {
  const { queue } = createQueue();
  void queue.process(2, () => until(1_000));
  const first = await queue.add({});
  await advance(100);
  const second = await queue.add({});
  await advance(100);
  expect(ids(await queue.getActive())).toEqual([first.id, second.id]);
  await advance(2_000);
  await queue.close();
});

it('reads jobs that were added without the Bull layer', async () => {
  const backend = memoryBackend();
  const { queue } = createQueue({ kiq: testKiq({ backend }) });
  await backend.add({ ...newJob({ queue: 'mail' }), data: null });
  await backend.add(newJob({ queue: 'mail' }));
  const [job] = await queue.getWaiting();
  expect(job?.toJSON()).toMatchObject({ name: 'test', data: {}, delay: 0, opts: { attempts: 1, delay: 0 } });
  expect(await queue.getWaiting()).toHaveLength(2);
});

it('ignores a job that is already removed', async () => {
  const { queue } = createQueue();
  const job = await queue.add({});
  await job.remove();
  await expect(job.remove()).resolves.toBeUndefined();
});

it('does not start a repeat whose first job could not be stored', async () => {
  const backend = memoryBackend();
  vi.spyOn(backend, 'add').mockRejectedValueOnce(new Error('store down'));
  const { queue } = createQueue({ kiq: testKiq({ backend }) });
  await expect(queue.add({}, { repeat: { every: 1_000 } })).rejects.toThrow('store down');
  await advance(5_000);
  expect(await queue.count()).toBe(0);
});

it('refuses a repeat without cron and every', async () => {
  const { queue } = createQueue();
  await expect(Reflect.apply(queue.add, queue, [{}, { repeat: {} }])).rejects.toThrow();
});

it('asks the backoffStrategies, also for a built-in name', async () => {
  const seen: unknown[] = [];
  const bank = async (...args: unknown[]) => {
    seen.push(args);
    return 1_000;
  };
  const { queue } = createQueue({ settings: { backoffStrategies: { bank, fixed: () => -1 } } });
  queue.process('*', boom);
  const backoff = { type: 'bank', delay: 5, options: { slow: true } };
  const custom = await queue.add({}, { attempts: 2, backoff });
  const replaced = await queue.add({}, { attempts: 2, backoff: 100 });
  const unknown = await queue.add({}, { attempts: 2, backoff: { type: 'toString' } });
  await advance(500);
  expect(custom.opts.backoff).toEqual(backoff);
  expect((await queue.getJob(custom.id))?.opts.backoff).toEqual(backoff);
  expect(await queue.getJob(replaced.id)).toMatchObject({ attemptsMade: 1, failedReason: 'boom' });
  expect(await queue.getJob(unknown.id)).toMatchObject({
    failedReason: 'boom (not retried: this worker has no function for the backoff toString)',
  });
  await advance(2_000);
  expect(seen).toEqual([[1, new Error('boom'), { slow: true }]]);
  await queue.close();
});

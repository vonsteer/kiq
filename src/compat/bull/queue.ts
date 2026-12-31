import { addAll } from '../../add-all.js';
import type { QueueEvents } from '../../events.js';
import { toError } from '../../run-job.js';
import type { Ctx } from '../../task.js';
import type { JobRecord, JobOptions as KiqJobOptions } from '../../types.js';
import type { Worker } from '../../worker.js';
import { runAllNow } from '../run-all.js';
import { setContext } from '../running-jobs.js';
import type { Untyped } from '../untyped.js';
import { bullBackoffDelay } from './backoff.js';
import { emitSafely, forwardEvents, forwardGlobalEvents } from './events.js';
import { Job } from './job.js';
import { assertQueueOptions, toKiqOptions } from './options.js';
import { callHandler, DEFAULT_JOB_NAME, parseProcessArgs } from './process-args.js';
import { QueueGetters } from './queue-getters.js';
import { isTooFarAway, nextSlotOptions, repeatMeta, toSchedule } from './repeat.js';
import { listRepeatables, type Repeatable, type RepeatableJob } from './repeatable-jobs.js';
import { type NewBullJob, newRecord, sendJob } from './send.js';
import { useBullTimeoutError } from './timeout.js';
import type {
  AddArgs,
  AdvancedSettings,
  BulkJob,
  JobOptions,
  ProcessArgs,
  ProcessFunction,
  QueueOptions,
  RemoveRepeatableArgs,
  RepeatOptions,
} from './types.js';
import {
  addUnsupportedQueueMethods,
  assertSupportedEvent,
  type UnsupportedQueueMethods,
  unsupported,
} from './unsupported.js';

// biome-ignore lint/correctness/noUnusedVariables: the class it merges with has the same type parameter
export interface Queue<T = Untyped> extends UnsupportedQueueMethods {}

/** A Bull queue that stores its jobs in kiq. */
// biome-ignore lint/suspicious/noUnsafeDeclarationMerging: addUnsupportedQueueMethods defines these methods
export class Queue<T = Untyped> extends QueueGetters<T> {
  closing: Promise<void> | undefined;
  readonly #defaults: JobOptions;
  readonly #settings: AdvancedSettings;
  readonly #handlers: Map<string, ProcessFunction<T>> = new Map();
  readonly #jobs: WeakMap<JobRecord, Job<T>> = new WeakMap();
  readonly #repeatables: Map<string, Repeatable> = new Map();
  readonly #workers: Worker[] = [];
  readonly #closed: PromiseWithResolvers<void> = Promise.withResolvers();
  #globalEvents: QueueEvents | undefined;
  #runsScheduler = false;
  #paused = false;

  constructor(name: string, options: QueueOptions) {
    assertQueueOptions(options);
    super(name, options.kiq);
    const { kiq, limiter, defaultJobOptions = {}, settings = {} } = options;
    const { repeat, ...defaults } = defaultJobOptions;
    toKiqOptions(defaults, kiq.capabilities);
    if (repeat) toSchedule({ queue: name, name: DEFAULT_JOB_NAME, jobId: undefined, repeat });
    if (limiter) kiq.queue(name, { rateLimit: { max: limiter.max, durationMs: limiter.duration } });
    this.#defaults = defaultJobOptions;
    this.#settings = settings;
    this.on('error', () => {});
    this.on('newListener', (event) => {
      assertSupportedEvent(event);
      if (!String(event).startsWith('global:')) return;
      this.#globalEvents ??= forwardGlobalEvents({ kiq, queue: this });
    });
  }

  get client(): never {
    throw unsupported('client');
  }

  async add(...args: AddArgs<T>): Promise<Job<T>> {
    const [name, data, given] = isNamed(args) ? args : ([DEFAULT_JOB_NAME, ...args] as const);
    const { repeat, ...opts } = { ...this.#defaults, ...given };
    const job = { name, data, opts: toKiqOptions(opts, this.kiq.capabilities) };
    return repeat ? this.#addRepeatable(job, repeat) : this.#add(job);
  }

  async addBulk(jobs: BulkJob<T>[]): Promise<Job<T>[]> {
    const checked = jobs.map(({ name, data, opts: given }) => {
      const { repeat, ...opts } = { ...this.#defaults, ...given };
      if (repeat) throw unsupported('repeat in addBulk');
      return { name: name ?? DEFAULT_JOB_NAME, data, opts: toKiqOptions(opts, this.kiq.capabilities) };
    });
    return addAll({ capabilities: this.kiq.capabilities, jobs: checked, add: (job) => this.#add(job) });
  }

  /** Each call adds its concurrency to the total of the queue. The promise resolves when the queue closes. */
  process(...args: ProcessArgs<T>): Promise<void> {
    const { name, concurrency, handler } = parseProcessArgs(args);
    if (this.#handlers.has(name)) throw new Error(`Cannot define the same handler twice ${name}`);
    this.#handlers.set(name, handler);
    return this.#consume(concurrency);
  }

  async removeRepeatable(...args: RemoveRepeatableArgs): Promise<void> {
    const [name, { jobId, ...repeat }] = args.length === 2 ? args : ([DEFAULT_JOB_NAME, args[0]] as const);
    await this.removeRepeatableByKey(toSchedule({ queue: this.name, name, jobId, repeat }).name);
  }

  /** Stops a repeat that this process added. */
  async removeRepeatableByKey(key: string): Promise<void> {
    if (this.#repeatables.delete(key)) await this.kiq.unschedule(key);
  }

  /** Lists the repeats that this process added. */
  async getRepeatableJobs(start = 0, end = -1, asc = false): Promise<RepeatableJob[]> {
    return listRepeatables({ repeatables: this.#repeatables.values(), start, end, asc });
  }

  async getRepeatableCount(): Promise<number> {
    return this.#repeatables.size;
  }

  retryJob(job: Job<T>): Promise<void> {
    return job.retry();
  }

  /** Runs all failed jobs again. `count` has no effect. */
  retryJobs(_opts?: { count?: number }): Promise<void> {
    return runAllNow({ kiq: this.kiq, queue: this.name, state: 'failed' });
  }

  /** Waits until the listeners for `global:` events hear them. */
  async isReady(): Promise<this> {
    await this.#globalEvents?.ready();
    return this;
  }

  /** Pauses the queue everywhere, or only here with `isLocal`, which waits for the running jobs. */
  async pause(isLocal = false, doNotWaitActive = false): Promise<void> {
    if (isLocal) await this.#pauseHere(doNotWaitActive);
    else await this.kiq.pause({ queue: this.name });
    emitSafely(this, () => this.emit('paused'));
  }

  async resume(isLocal = false): Promise<void> {
    if (isLocal) this.#resumeHere();
    else await this.kiq.resume({ queue: this.name });
    emitSafely(this, () => this.emit('resumed'));
  }

  async isPaused(isLocal = false): Promise<boolean> {
    return isLocal ? this.#paused : (await this.kiq.pausedQueues()).includes(this.name);
  }

  /** Waits for running jobs, or gives them back at once with `doNotWaitJobs`. */
  close(doNotWaitJobs = false): Promise<void> {
    this.closing ??= this.#close(doNotWaitJobs ? 0 : Number.POSITIVE_INFINITY);
    return this.closing;
  }

  protected override toJob(record: JobRecord): Job<T> {
    const known = this.#jobs.get(record);
    if (known) return known;
    const handle = this.kiq.handle({ queue: this.name, id: record.id });
    const job = new Job<T>({ queue: this, handle, record });
    this.#jobs.set(record, job);
    return job;
  }

  async #add(job: NewBullJob<T>): Promise<Job<T>> {
    const createdAt = Date.now();
    const { id } = await sendJob({ kiq: this.kiq, queue: this.name, ...job });
    const added = this.toJob(newRecord({ queue: this.name, id, createdAt, ...job }));
    if (added.delay === 0) emitSafely(this, () => this.emit('waiting', id, null));
    return added;
  }

  async #addRepeatable(given: NewBullJob<T>, repeat: RepeatOptions): Promise<Job<T>> {
    const { jobId, ...options } = given.opts;
    const job = { ...given, meta: repeatMeta(repeat) };
    const schedule = toSchedule({ queue: this.name, name: job.name, jobId, repeat });
    const slot = { ...job, opts: { ...options, ...(await nextSlotOptions({ options, schedule })) } };
    const first = await this.#add(slot).catch((error) => {
      if (!isTooFarAway(error)) throw error;
      return this.toJob(newRecord({ queue: this.name, createdAt: Date.now(), ...slot }));
    });
    const kiq = (_: T, next: KiqJobOptions = {}): Promise<{ cancel(): Promise<boolean> }> =>
      sendJob({ kiq: this.kiq, queue: this.name, ...job, opts: { ...options, ...next } });
    this.kiq.schedule({ options, kiq }, job.data, schedule);
    this.#repeatables.set(schedule.name, { name: job.name, jobId, schedule });
    if (!this.#runsScheduler) this.kiq.startScheduler();
    this.#runsScheduler = true;
    return first;
  }

  async #consume(concurrency: number): Promise<void> {
    try {
      await Promise.resolve();
      if (!Number.isInteger(concurrency)) throw new Error('Cannot set Float as concurrency');
      if (concurrency !== 0 && !this.closing) await this.#startWorker(concurrency);
    } catch (error) {
      emitSafely(this, () => this.emit('error', toError(error)));
      throw error;
    }
    await this.#closed.promise;
  }

  #startWorker(concurrency: number): Promise<void> {
    const { lockDuration, maxStalledCount = 1, backoffStrategies } = this.#settings;
    const worker = this.kiq.worker({
      queues: [this.name],
      concurrency,
      maxStalledCount,
      backoffDelay: bullBackoffDelay(backoffStrategies),
      ...(lockDuration ? { leaseMs: lockDuration } : {}),
      handler: (_, ctx) => {
        useBullTimeoutError({ signal: ctx.signal, timeoutMs: ctx.job.opts.timeoutMs });
        return this.#run(ctx);
      },
    });
    this.#workers.push(worker);
    if (this.#paused) void worker.pause();
    forwardEvents<T>({ worker, queue: this, maxStalledCount, toJob: (record) => this.toJob(record) });
    return worker.start();
  }

  async #pauseHere(doNotWaitActive: boolean): Promise<void> {
    this.#paused = true;
    const idle = Promise.all(this.#workers.map((worker) => worker.pause()));
    if (!doNotWaitActive) await idle;
  }

  #resumeHere(): void {
    this.#paused = false;
    for (const worker of this.#workers) worker.resume();
  }

  #run(ctx: Ctx): Promise<unknown> {
    const { job: record } = ctx;
    const handler = this.#handlers.get(record.name) ?? this.#handlers.get('*');
    if (!handler) throw new Error(`Missing process handler for job type ${record.name}`);
    const job = this.toJob(record);
    setContext(job, ctx);
    const jobPromise = callHandler(handler, job);
    emitSafely(this, () => this.emit('active', job, jobPromise, 'waiting'));
    return jobPromise;
  }

  async #close(timeoutMs: number): Promise<void> {
    await Promise.all(this.#workers.map((worker) => worker.close(timeoutMs)));
    await this.#globalEvents?.close();
    if (this.#runsScheduler) await this.kiq.stopScheduler();
    this.#closed.resolve();
    emitSafely(this, () => this.emit('close'));
  }
}

addUnsupportedQueueMethods(Queue.prototype);

function isNamed<T>(args: AddArgs<T>): args is [name: string, data: T, opts?: JobOptions | undefined] {
  return typeof args[0] === 'string';
}

import { randomUUID } from 'node:crypto';
import { trustTaskType } from '../../codec.js';
import type { Kiq } from '../../kiq.js';
import { toError } from '../../run-job.js';
import type { Ctx } from '../../task.js';
import type { JobRecord } from '../../types.js';
import type { Worker as KiqWorker } from '../../worker.js';
import { setContext } from '../running-jobs.js';
import type { Untyped } from '../untyped.js';
import { type AdvancedOptions, applyBackoff } from './backoff-strategy.js';
import { type Job, jobFromRecord } from './job.js';
import { assertNameAndKiq } from './queue-options.js';
import { assertSupportedKeys, type RefusingEmitter, refusingEmitter, unsupported } from './unsupported.js';
import {
  WORKER_METHODS,
  WORKER_STATICS,
  type WorkerMethod,
  type WorkerStatic,
} from './unsupported-methods.js';

export type Processor<DataType = Untyped, ReturnType = Untyped, NameType extends string = string> = (
  job: Job<DataType, NoInfer<ReturnType>, NameType>,
  token?: string,
  signal?: AbortSignal,
) => Promise<ReturnType>;

/** At most `max` jobs per `duration` milliseconds, over all workers. */
export interface RateLimiterOptions {
  max: number;
  duration: number;
}

export interface WorkerOptions {
  kiq: Kiq;
  concurrency?: number;
  limiter?: RateLimiterOptions;
  /** How long a job stays ours if this process dies, in milliseconds. */
  lockDuration?: number;
  maxStalledCount?: number;
  autorun?: boolean;
  settings?: AdvancedOptions;
  /** Has no effect, like every option below. */
  stalledInterval?: number;
  drainDelay?: number;
  lockRenewTime?: number;
  runRetryDelay?: number;
  skipStalledCheck?: boolean;
  skipVersionCheck?: boolean;
  prefix?: string;
}

export interface WorkerEvents<DataType, ReturnType, NameType extends string> {
  active: [job: Job<DataType, ReturnType, NameType>, prev: string];
  completed: [job: Job<DataType, ReturnType, NameType>, result: ReturnType, prev: string];
  failed: [job: Job<DataType, ReturnType, NameType>, error: Error, prev: string];
  stalled: [jobId: string, prev: string];
  progress: [job: Job<DataType, ReturnType, NameType>, progress: Untyped];
  error: [error: Error];
  ready: [];
  paused: [];
  resumed: [];
  closing: [message: string];
  closed: [];
}

const SUPPORTED: readonly (keyof WorkerOptions | 'connection')[] = [
  'kiq',
  'connection',
  'concurrency',
  'limiter',
  'lockDuration',
  'maxStalledCount',
  'autorun',
  'settings',
  'stalledInterval',
  'drainDelay',
  'lockRenewTime',
  'runRetryDelay',
  'skipStalledCheck',
  'skipVersionCheck',
  'prefix',
];

const WorkerBase: RefusingEmitter<WorkerMethod, WorkerStatic> = refusingEmitter({
  methods: WORKER_METHODS,
  statics: WORKER_STATICS,
  events: [
    'active',
    'completed',
    'failed',
    'stalled',
    'progress',
    'error',
    'ready',
    'paused',
    'resumed',
    'closing',
    'closed',
  ],
});

/** BullMQ's `Worker` on top of kiq. */
export class Worker<
  DataType = Untyped,
  ReturnType = Untyped,
  NameType extends string = string,
> extends WorkerBase<WorkerEvents<DataType, ReturnType, NameType>> {
  readonly id: string = randomUUID();
  readonly name: string;
  readonly opts: WorkerOptions & { concurrency: number };
  readonly #worker: KiqWorker;
  readonly #processor: Processor<DataType, ReturnType, NameType>;
  readonly #jobs: WeakMap<JobRecord, Job<DataType, ReturnType, NameType>> = new WeakMap();
  #attempts = 0;
  #running = false;
  #paused = false;
  readonly #closed: PromiseWithResolvers<void> = Promise.withResolvers();
  #closing: Promise<void> | undefined;

  constructor(name: string, processor: Processor<DataType, ReturnType, NameType>, opts: WorkerOptions) {
    super();
    assertNameAndKiq(name, opts);
    assertSupportedKeys({ given: opts, supported: SUPPORTED });
    assertSupportedKeys({ given: opts.settings ?? {}, supported: ['backoffStrategy'], path: 'settings.' });
    assertProcessor(processor);
    const { concurrency = 1, lockDuration = 30_000, maxStalledCount = 1, autorun = true } = opts;
    assertLimits({ concurrency, maxStalledCount });
    this.name = name;
    this.opts = { ...opts, concurrency, lockDuration, maxStalledCount, autorun };
    this.#processor = processor;
    if (opts.limiter) setRateLimit({ kiq: opts.kiq, queue: name, limiter: opts.limiter });
    this.#worker = opts.kiq.worker({
      queues: [name],
      concurrency,
      leaseMs: lockDuration,
      maxStalledCount,
      handler: (_, ctx) => this.#process(ctx),
      backoffDelay: (failed) =>
        applyBackoff(failed, { job: this.#jobOf(failed.job), strategy: opts.settings?.backoffStrategy }),
    });
    this.#forwardEvents();
    if (autorun) void this.run();
    setTimeout(() => this.#safely(() => this.emit('ready')), 0);
  }

  get concurrency(): number {
    return this.opts.concurrency;
  }

  set concurrency(_: number) {
    throw unsupported('changing concurrency');
  }

  /** Resolves when the worker is closed. */
  async run(): Promise<void> {
    if (this.#running) throw new Error('Worker is already running.');
    if (this.#closing) return;
    this.#running = true;
    await this.#worker.start();
    await this.#closed.promise;
  }

  isRunning(): boolean {
    return this.#running;
  }

  /** Stops taking jobs, and waits for the running ones unless `doNotWaitActive` is set. */
  async pause(doNotWaitActive = false): Promise<void> {
    if (this.#paused) return;
    this.#paused = true;
    const idle = this.#worker.pause();
    if (!doNotWaitActive) await idle;
    this.#safely(() => this.emit('paused'));
  }

  async resume(): Promise<void> {
    if (this.#running && !this.#paused) return;
    this.#paused = false;
    this.#worker.resume();
    if (!this.#running) void this.run();
    this.#safely(() => this.emit('resumed'));
  }

  isPaused(): boolean {
    return this.#paused;
  }

  async waitUntilReady(): Promise<void> {}

  /** Waits for running jobs. With `force` it aborts them and gives them back to the queue. */
  close(force = false): Promise<void> {
    this.#closing ??= this.#close(force);
    return this.#closing;
  }

  async #close(force: boolean): Promise<void> {
    this.#safely(() => this.emit('closing', 'closing queue'));
    await this.#worker.close(force ? 0 : Number.POSITIVE_INFINITY);
    this.#running = false;
    this.#closed.resolve();
    this.#safely(() => this.emit('closed'));
  }

  #process(ctx: Ctx): Promise<ReturnType> {
    this.#attempts += 1;
    const job = this.#jobOf(ctx.job);
    setContext(job, ctx);
    return this.#processor(job, `${this.id}:${this.#attempts}`, ctx.signal);
  }

  #jobOf(record: JobRecord): Job<DataType, ReturnType, NameType> {
    const known = this.#jobs.get(record);
    if (known) return known;
    const job = jobFromRecord<DataType, ReturnType, NameType>(this, record);
    this.#jobs.set(record, job);
    return job;
  }

  #forwardEvents(): void {
    this.#worker.on('active', (record) => this.#onActive(record));
    this.#worker.on('completed', (record, result) => this.#onCompleted(record, result));
    this.#worker.on('retrying', (record, error) => this.#emitFailed(this.#jobOf(record), error));
    this.#worker.on('failed', (record, error) => this.#onFailed(record, error));
    this.#worker.on('progress', (record, progress) =>
      this.#safely(() => this.emit('progress', this.#jobOf(record), progress)),
    );
    this.#worker.on('stalled', ({ id }) => this.#safely(() => this.emit('stalled', id, 'active')));
    this.#worker.on('error', (error) => this.#emitError(error));
  }

  #onActive(record: JobRecord): void {
    this.#safely(() => this.emit('active', this.#jobOf(record), 'waiting'));
  }

  #onCompleted(record: JobRecord, value: unknown): void {
    const job = this.#jobOf(record);
    const result = trustTaskType<ReturnType>(value);
    job.attemptsMade += 1;
    job.finishedOn = Date.now();
    job.returnvalue = trustTaskType<ReturnType>(value || undefined);
    this.#safely(() => this.emit('completed', job, result, 'active'));
  }

  #onFailed(record: JobRecord, error: Error): void {
    if (!this.#jobs.has(record)) this.#onActive(record);
    const job = this.#jobOf(record);
    job.finishedOn = Date.now();
    this.#emitFailed(job, error);
  }

  #emitFailed(job: Job<DataType, ReturnType, NameType>, error: Error): void {
    job.attemptsMade += 1;
    job.failedReason = error.message;
    this.#safely(() => this.emit('failed', job, error, 'active'));
  }

  #emitError(error: Error): void {
    try {
      this.emit('error', error);
    } catch (unheard) {
      console.error(unheard);
    }
  }

  #safely(emit: () => void): void {
    try {
      emit();
    } catch (error) {
      this.#emitError(toError(error));
    }
  }
}

function assertProcessor(processor: unknown): void {
  if (typeof processor === 'function') return;
  throw unsupported(processor ? 'a sandboxed processor' : 'a worker without a processor');
}

function assertLimits(args: { concurrency: number; maxStalledCount: number }): void {
  if (!(args.concurrency >= 1 && Number.isFinite(args.concurrency))) {
    throw new Error('concurrency must be a finite number greater than 0');
  }
  if (!(args.maxStalledCount >= 0)) throw new Error('maxStalledCount must be greater or equal than 0');
}

function setRateLimit(args: { kiq: Kiq; queue: string; limiter: RateLimiterOptions }): void {
  const { kiq, queue, limiter } = args;
  assertSupportedKeys({ given: limiter, supported: ['max', 'duration'], path: 'limiter.' });
  kiq.queue(queue, { rateLimit: { max: limiter.max, durationMs: limiter.duration } });
}

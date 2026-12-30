import { trustTaskType } from '../../codec.js';
import { KiqTimeoutError } from '../../errors.js';
import type { JobHandle } from '../../handle.js';
import type { Ctx } from '../../task.js';
import type { JobRecord } from '../../types.js';
import { contextOf } from '../running-jobs.js';
import type { Untyped } from '../untyped.js';
import { toBullOptions } from './options.js';
import type { Queue } from './queue.js';
import { repeatOf } from './repeat.js';
import type { JobOptions, JobStatus } from './types.js';
import { addUnsupportedJobMethods, type UnsupportedJobMethods, unsupported } from './unsupported.js';

const FINISHED_WATCHDOG_MS = 5_000;
const STALLED_OUT = 'job stalled more than allowable limit';

// biome-ignore lint/correctness/noUnusedVariables: the class it merges with has the same type parameter
export interface Job<T = Untyped> extends UnsupportedJobMethods {}

/** A job with the fields and methods of a Bull job. */
// biome-ignore lint/suspicious/noUnsafeDeclarationMerging: addUnsupportedJobMethods defines these methods
export class Job<T = Untyped> {
  readonly id: string;
  readonly name: string;
  readonly queue: Queue<T>;
  data: T;
  opts: JobOptions;
  attemptsMade: number;
  timestamp: number;
  delay: number;
  processedOn: number | undefined;
  finishedOn: number | undefined;
  returnvalue: unknown;
  failedReason: string | undefined;
  #progress: unknown;
  #isDiscarded = false;
  readonly #handle: JobHandle<unknown>;

  constructor(args: { queue: Queue<T>; handle: JobHandle<unknown>; record: JobRecord }) {
    const { queue, handle, record } = args;
    const { delay = 0 } = record.opts;
    this.id = record.id;
    this.name = record.name;
    this.queue = queue;
    this.data = trustTaskType<T>(record.data);
    this.opts = { ...toBullOptions(record.opts), repeat: repeatOf(record.meta) };
    this.attemptsMade = failedAttempts(record);
    this.timestamp = record.createdAt;
    this.delay = record.state === 'delayed' && record.attemptsMade === 0 ? delay : 0;
    this.processedOn = record.startedAt;
    this.finishedOn = 'finishedAt' in record ? record.finishedAt : undefined;
    this.returnvalue = record.state === 'completed' ? record.result : null;
    this.failedReason = failedReason(record);
    this.#progress = record.progress ?? 0;
    this.#handle = handle;
  }

  get stacktrace(): never {
    throw unsupported('job.stacktrace');
  }

  /** Replaces the data of the job. Only its processor can. */
  async update(data: T): Promise<void> {
    const context = this.#context('update');
    this.data = data;
    await context.updateData(data);
  }

  /** Returns the progress, or stores a new one. Only the processor of the job can store it. */
  progress(): Untyped;
  progress(value: unknown): Promise<void>;
  progress(value?: unknown): unknown {
    if (value === undefined) return this.#progress;
    return this.#setProgress(value);
  }

  /** The job is not retried if this attempt fails. */
  async discard(): Promise<void> {
    this.#context('discard').discard();
    this.#isDiscarded = true;
  }

  isDiscarded(): boolean {
    return this.#isDiscarded;
  }

  /** Removes the job if it is waiting or delayed. */
  async remove(): Promise<void> {
    if (await this.#handle.cancel()) return;
    if (await this.#handle.state()) throw new Error(`Could not remove job ${this.id}`);
  }

  /** Runs a failed job again, with all its attempts. */
  async retry(): Promise<void> {
    const state = await this.#handle.state();
    if (!state) throw new Error("Couldn't retry job: The job doesn't exist");
    if (state === 'active') throw new Error("Couldn't retry job: The job is locked");
    if (state !== 'failed' || !(await this.#handle.runNow())) {
      throw new Error("Couldn't retry job: The job has been already retried or has not failed");
    }
    Object.assign(this, { attemptsMade: 0, failedReason: undefined });
    Object.assign(this, { finishedOn: undefined, processedOn: undefined });
  }

  /** Runs a delayed job now. */
  async promote(): Promise<void> {
    if ((await this.isDelayed()) && (await this.#handle.runNow())) return;
    throw new Error(`Job ${this.id} is not in a delayed state`);
  }

  async getState(): Promise<JobStatus | 'stuck'> {
    return (await this.#handle.state()) ?? 'stuck';
  }

  /** Waits until the job completes and returns its result, or throws the reason it failed. */
  async finished(): Promise<unknown> {
    while (true) {
      try {
        return await this.#handle.result({ timeout: FINISHED_WATCHDOG_MS });
      } catch (error) {
        if (!(error instanceof KiqTimeoutError)) throw error;
        if (this.queue.closing) {
          throw new Error('cannot check if job is finished in a closing queue.');
        }
      }
    }
  }

  isCompleted(): Promise<boolean> {
    return this.#isIn('completed');
  }

  isFailed(): Promise<boolean> {
    return this.#isIn('failed');
  }

  isDelayed(): Promise<boolean> {
    return this.#isIn('delayed');
  }

  isActive(): Promise<boolean> {
    return this.#isIn('active');
  }

  isWaiting(): Promise<boolean> {
    return this.#isIn('waiting');
  }

  isPaused(): Promise<boolean> {
    return this.#isIn('paused');
  }

  isStuck(): Promise<boolean> {
    return this.#isIn('stuck');
  }

  toJSON(): object {
    const { id, name, data, opts, delay, timestamp, attemptsMade } = this;
    return {
      ...{ id, name, data: data || {}, opts, delay, timestamp, attemptsMade },
      progress: this.#progress,
      failedReason: this.failedReason,
      returnvalue: this.returnvalue || null,
      finishedOn: this.finishedOn ?? null,
      processedOn: this.processedOn ?? null,
    };
  }

  async #setProgress(value: unknown): Promise<void> {
    const context = this.#context('progress');
    this.#progress = value;
    await context.updateProgress(value);
  }

  #context(method: string): Ctx {
    const context = contextOf(this);
    if (!context) throw unsupported(`job.${method} outside the processor of the job`);
    return context;
  }

  async #isIn(state: JobStatus | 'stuck'): Promise<boolean> {
    return (await this.getState()) === state;
  }
}

addUnsupportedJobMethods(Job.prototype);

/** Updates the job the way Bull does before it emits `completed`. */
export function markCompleted<T>(job: Job<T>, result: unknown): void {
  job.returnvalue = result || 0;
  job.finishedOn = Date.now();
}

/** Updates the job the way Bull does before it emits `failed`. */
export function markFailed<T>(args: { job: Job<T>; error: Error; final: boolean }): void {
  const { job, error, final } = args;
  job.failedReason = error.message;
  if (error.message !== STALLED_OUT) job.attemptsMade += 1;
  if (final) job.finishedOn = Date.now();
}

/** kiq counts an attempt when it starts, Bull when it fails, and Bull doesn't count stalls. */
function failedAttempts(record: JobRecord): number {
  const started = record.attemptsMade - record.stalledCount;
  const lastOneDidNotFail =
    record.state === 'active' ||
    record.state === 'completed' ||
    (record.state === 'failed' && record.error === STALLED_OUT);
  return lastOneDidNotFail ? started - 1 : started;
}

function failedReason(record: JobRecord): string | undefined {
  if (record.state === 'failed') return record.error;
  return 'lastError' in record ? record.lastError : undefined;
}

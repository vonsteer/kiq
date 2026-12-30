import { trustTaskType } from '../../codec.js';
import { KiqTimeoutError } from '../../errors.js';
import type { JobHandle } from '../../handle.js';
import type { JobRecord } from '../../types.js';
import type { Untyped } from '../untyped.js';
import { toBullOptions } from './options.js';
import type { Queue } from './queue.js';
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
  readonly #handle: JobHandle<unknown>;

  constructor(args: { queue: Queue<T>; handle: JobHandle<unknown>; record: JobRecord }) {
    const { queue, handle, record } = args;
    const { delay = 0 } = record.opts;
    this.id = record.id;
    this.name = record.name;
    this.queue = queue;
    this.data = trustTaskType<T>(record.data);
    this.opts = toBullOptions(record.opts);
    this.attemptsMade = failedAttempts(record);
    this.timestamp = record.createdAt;
    this.delay = record.state === 'delayed' && record.attemptsMade === 0 ? delay : 0;
    this.processedOn = record.startedAt;
    this.finishedOn = 'finishedAt' in record ? record.finishedAt : undefined;
    this.returnvalue = record.state === 'completed' ? record.result : null;
    this.failedReason = failedReason(record);
    this.#handle = handle;
  }

  get stacktrace(): never {
    throw unsupported('job.stacktrace');
  }

  /** Removes the job if it is waiting or delayed. */
  async remove(): Promise<void> {
    if (await this.#handle.cancel()) return;
    if (await this.#handle.state()) throw new Error(`Could not remove job ${this.id}`);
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
      failedReason: this.failedReason,
      returnvalue: this.returnvalue || null,
      finishedOn: this.finishedOn ?? null,
      processedOn: this.processedOn ?? null,
    };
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

import { backoffDelay } from '../../backoff.js';
import { AFTER_CHILDREN } from '../../children.js';
import { trustTaskType } from '../../codec.js';
import type { Ctx } from '../../task.js';
import type { JobRecord, JobRef } from '../../types.js';
import { contextOf } from '../running-jobs.js';
import type { Untyped } from '../untyped.js';
import { fromKiqOptions, type JobsOptions } from './job-options.js';
import { type JobState, toBullState } from './job-state.js';
import type { JobSource } from './queue-options.js';
import { assertSupportedKeys, type RefusingClass, refusingClass, unsupported } from './unsupported.js';
import type { JobMethod, JobStatic } from './unsupported-methods.js';
import { JOB_METHODS, JOB_STATICS } from './unsupported-methods.js';

const JobBase: RefusingClass<JobMethod, JobStatic> = refusingClass({
  methods: JOB_METHODS,
  statics: JOB_STATICS,
});

/** A job as BullMQ shows it. Get one from a `Queue`, a processor or a `Worker` event. */
export class Job<DataType = Untyped, ReturnType = Untyped, NameType extends string = string> extends JobBase {
  readonly #source: JobSource;
  readonly id: string;
  name: NameType;
  data: DataType;
  opts: JobsOptions;
  timestamp: number = Date.now();
  delay: number;
  priority: number;
  attemptsStarted = 0;
  attemptsMade = 0;
  stalledCounter = 0;
  progress: Untyped = 0;
  returnvalue: ReturnType = trustTaskType<ReturnType>(null);
  failedReason?: string;
  deduplicationId?: string;
  processedOn?: number;
  finishedOn?: number;

  constructor(source: JobSource, job: { id: string; name: NameType; data: DataType; opts: JobsOptions }) {
    super();
    this.#source = source;
    this.id = job.id;
    this.name = job.name;
    this.data = job.data;
    this.opts = job.opts;
    this.delay = job.opts.delay ?? 0;
    this.priority = job.opts.priority ?? 0;
    if (job.opts.deduplication) this.deduplicationId = job.opts.deduplication.id;
  }

  static async fromId<D = Untyped, R = Untyped, N extends string = string>(
    queue: JobSource,
    jobId: string,
  ): Promise<Job<D, R, N> | undefined> {
    const record = await queue.opts.kiq.get({ queue: queue.name, id: jobId });
    return record ? jobFromRecord<D, R, N>(queue, record) : undefined;
  }

  get queueName(): string {
    return this.#source.name;
  }

  toJSON(): object {
    return { ...this };
  }

  /** Replaces the data of the job. Only its processor can. */
  async updateData(data: DataType): Promise<void> {
    const context = this.#context('updateData');
    this.data = data;
    await context.updateData(data);
  }

  /** Stores the progress for the next attempts, and emits `progress`. Only the processor of the job can. */
  async updateProgress(progress: unknown): Promise<void> {
    const context = this.#context('updateProgress');
    this.progress = progress;
    await context.updateProgress(progress);
  }

  /** Throws if the job is running. */
  async remove(): Promise<void> {
    if ((await removeJob(this.#source, this.id)) === 1) return;
    throw new Error(`Job ${this.id} could not be removed because it is locked by another worker`);
  }

  /** Runs a failed job again, with all its attempts, as with `resetAttemptsMade` in BullMQ. */
  async retry(
    state: 'failed' | 'completed' = 'failed',
    _opts?: { resetAttemptsMade?: boolean; resetAttemptsStarted?: boolean },
  ): Promise<void> {
    if (state !== 'failed') throw unsupported(`retry() of a ${state} job`);
    await this.#runNow({ state, command: 'reprocessJob' });
    Object.assign(this, { attemptsMade: 0, attemptsStarted: 0, returnvalue: null });
    delete this.failedReason;
    delete this.finishedOn;
    delete this.processedOn;
  }

  /** Runs a delayed job now. */
  async promote(): Promise<void> {
    await this.#runNow({ state: 'delayed', command: 'promote' });
    this.delay = 0;
  }

  /** What the children of this job in a flow returned, under keys like `bull:queue:id`. */
  async getChildrenValues<Value = Untyped>(): Promise<Record<string, Value>> {
    const results = await this.#source.opts.kiq.childResults(refTo(this.#source, this.id));
    return Object.fromEntries(results.map((child) => [bullKey(child), trustTaskType<Value>(child.result)]));
  }

  /** The children that completed, with what they returned, and the keys of the others. */
  async getDependencies(opts: object = {}): Promise<{
    processed: Record<string, Untyped>;
    unprocessed: string[];
  }> {
    assertSupportedKeys({ given: opts, supported: [] });
    const processed = await this.getChildrenValues();
    const record = await this.#source.opts.kiq.get(refTo(this.#source, this.id));
    const keys = (record?.children ?? []).map(bullKey);
    return { processed, unprocessed: keys.filter((key) => !Object.hasOwn(processed, key)) };
  }

  async getState(): Promise<JobState | 'unknown'> {
    const { kiq } = this.#source.opts;
    const ref = refTo(this.#source, this.id);
    const state = await kiq.handle(ref).state();
    if (state === 'delayed' && (await kiq.get(ref))?.runAt === AFTER_CHILDREN) return 'waiting-children';
    return state ? toBullState({ state, priority: this.priority }) : 'unknown';
  }

  async isCompleted(): Promise<boolean> {
    return (await this.getState()) === 'completed';
  }

  async isFailed(): Promise<boolean> {
    return (await this.getState()) === 'failed';
  }

  async isDelayed(): Promise<boolean> {
    return (await this.getState()) === 'delayed';
  }

  async isActive(): Promise<boolean> {
    return (await this.getState()) === 'active';
  }

  async isWaiting(): Promise<boolean> {
    return (await this.getState()) === 'waiting';
  }

  async isWaitingChildren(): Promise<boolean> {
    return (await this.getState()) === 'waiting-children';
  }

  async #runNow(args: { state: 'failed' | 'delayed'; command: string }): Promise<void> {
    const { state, command } = args;
    const handle = this.#source.opts.kiq.handle(refTo(this.#source, this.id));
    const current = await handle.state();
    if (!current) throw new Error(`Missing key for job ${this.id}. ${command}`);
    if (current === state && (await handle.runNow())) return;
    throw new Error(`Job ${this.id} is not in the ${state} state. ${command}`);
  }

  #context(method: string): Ctx {
    const context = contextOf(this);
    if (!context) throw unsupported(`${method} outside the processor of the job`);
    return context;
  }
}

export function jobFromRecord<D, R, N extends string>(source: JobSource, record: JobRecord): Job<D, R, N> {
  const job = new Job<D, R, N>(source, {
    id: record.id,
    name: trustTaskType<N>(record.name),
    data: trustTaskType<D>(record.data),
    opts: fromKiqOptions(record.opts),
  });
  job.timestamp = record.createdAt;
  job.attemptsStarted = record.attemptsMade;
  job.attemptsMade = finishedAttempts(record);
  job.stalledCounter = record.stalledCount;
  job.delay = currentDelay(record);
  if (record.progress !== undefined) job.progress = record.progress;
  if (record.startedAt !== undefined) job.processedOn = record.startedAt;
  if ('finishedAt' in record) job.finishedOn = record.finishedAt;
  if (record.state === 'completed') job.returnvalue = trustTaskType<R>(record.result);
  const reason = failedReasonOf(record);
  if (reason !== undefined) job.failedReason = reason;
  return job;
}

/** Returns BullMQ's codes: 1 when the job is gone, also if it never existed, and 0 when it is running. */
export async function removeJob(source: JobSource, id: string): Promise<number> {
  const handle = source.opts.kiq.handle(refTo(source, id));
  if (await handle.cancel()) return 1;
  const state = await handle.state();
  if (state === 'completed' || state === 'failed') throw unsupported(`remove() of a ${state} job`);
  return state ? 0 : 1;
}

/** The Redis key that BullMQ gives a job with its default prefix. */
function bullKey({ queue, id }: JobRef): string {
  return `bull:${queue}:${id}`;
}

function refTo(source: JobSource, id: string): JobRef {
  return { queue: source.name, id };
}

function finishedAttempts({ attemptsMade, stalledCount, state }: JobRecord): number {
  return attemptsMade - stalledCount - (state === 'active' ? 1 : 0);
}

function currentDelay(record: JobRecord): number {
  if (record.state !== 'delayed') return 0;
  const attempt = finishedAttempts(record);
  const { delay = 0, backoff } = record.opts;
  if (attempt > 0 && backoff?.type === 'custom') return Math.max(record.runAt - Date.now(), 0);
  return attempt === 0 ? delay : backoffDelay({ attempt, backoff });
}

function failedReasonOf(record: JobRecord): string | undefined {
  if (record.state === 'failed') return record.error;
  return 'lastError' in record ? record.lastError : undefined;
}

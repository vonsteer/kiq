import type { Backoff, JobOptions } from '../../types.js';
import { checkedJobId } from './job-id.js';
import { assertSupportedKeys, unsupported } from './unsupported.js';

export interface BackoffOptions {
  type: 'fixed' | 'exponential';
  delay?: number;
}

/** How long to keep a finished job. `age` is in seconds. */
export interface KeepJobs {
  age: number;
}

/** The BullMQ job options that kiq has. Any other option throws. */
export interface JobsOptions {
  jobId?: string;
  /** Milliseconds. */
  delay?: number;
  attempts?: number;
  /** A number is a fixed delay in milliseconds. */
  backoff?: number | BackoffOptions;
  priority?: number;
  removeOnComplete?: boolean | KeepJobs;
  removeOnFail?: boolean | KeepJobs;
}

export type DefaultJobOptions = Omit<JobsOptions, 'jobId'>;
export type BulkJobOptions = JobsOptions;

const SUPPORTED: readonly (keyof JobsOptions)[] = [
  'jobId',
  'delay',
  'attempts',
  'backoff',
  'priority',
  'removeOnComplete',
  'removeOnFail',
];
const PRIORITY_LIMIT = 2 ** 21 - 1;

export function toKiqOptions(opts: JobsOptions): JobOptions {
  assertSupportedKeys({ given: opts, supported: SUPPORTED });
  const { jobId, delay, attempts, backoff, priority } = opts;
  const keepCompletedMs = toKeepMs('removeOnComplete', opts.removeOnComplete);
  const keepFailedMs = toKeepMs('removeOnFail', opts.removeOnFail);
  const converted: JobOptions = { attempts: Math.max(attempts ?? 1, 1) };
  if (jobId) converted.jobId = checkedJobId(jobId);
  if (delay !== undefined) converted.delay = delay;
  if (backoff !== undefined) converted.backoff = toKiqBackoff(backoff);
  if (priority !== undefined) converted.priority = checkedPriority(priority);
  if (keepCompletedMs !== undefined) converted.keepCompletedMs = keepCompletedMs;
  if (keepFailedMs !== undefined) converted.keepFailedMs = keepFailedMs;
  return converted;
}

export function fromKiqOptions(opts: JobOptions): JobsOptions {
  const { keepCompletedMs, keepFailedMs, timeoutMs: _, ...same } = opts;
  const converted: JobsOptions = same;
  if (keepCompletedMs !== undefined) converted.removeOnComplete = fromKeepMs(keepCompletedMs);
  if (keepFailedMs !== undefined) converted.removeOnFail = fromKeepMs(keepFailedMs);
  return converted;
}

export function toKiqBackoff(backoff: number | BackoffOptions): Backoff {
  if (typeof backoff === 'number') return { type: 'fixed', delay: backoff };
  assertSupportedKeys({ given: backoff, supported: ['type', 'delay'], path: 'backoff.' });
  const { type, delay = 0 } = backoff;
  if (type !== 'fixed' && type !== 'exponential') throw unsupported(`the backoff type ${String(type)}`);
  return { type, delay };
}

function toKeepMs(option: string, keep: boolean | KeepJobs | undefined): number | undefined {
  if (keep === undefined || keep === false) return undefined;
  if (keep === true) return 0;
  if (typeof keep !== 'object') throw unsupported(`a number of jobs in ${option}`);
  assertSupportedKeys({ given: keep, supported: ['age'], path: `${option}.` });
  if (typeof keep.age !== 'number') throw unsupported(`${option} without an age`);
  return keep.age * 1_000;
}

function fromKeepMs(ms: number): boolean | KeepJobs {
  return ms === 0 || { age: ms / 1_000 };
}

function checkedPriority(priority: number): number {
  if (!Number.isInteger(priority)) throw new Error('Priority should not be float');
  if (priority < 0 || priority > PRIORITY_LIMIT) {
    throw new Error(`Priority should be between 0 and ${PRIORITY_LIMIT}`);
  }
  return priority;
}

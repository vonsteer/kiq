import type { Backoff, JobOptions } from '../../types.js';
import { fromKeepMs, KEEP_KEYS, type KeepJobs, toKeepMs } from '../keep-jobs.js';
import { checkedJobId } from './job-id.js';
import { assertSupportedKeys, unsupported } from './unsupported.js';

export interface BackoffOptions {
  type: 'fixed' | 'exponential';
  delay?: number;
}

export type { KeepJobs };

/** The BullMQ job options that kiq has. Any other option throws. */
export interface JobsOptions {
  jobId?: string;
  /** Milliseconds. */
  delay?: number;
  attempts?: number;
  /** A number is a fixed delay in milliseconds. */
  backoff?: number | BackoffOptions;
  priority?: number;
  removeOnComplete?: boolean | number | KeepJobs;
  removeOnFail?: boolean | number | KeepJobs;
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
  const keepCompletedMs = toCheckedKeepMs('removeOnComplete', opts.removeOnComplete);
  const keepFailedMs = toCheckedKeepMs('removeOnFail', opts.removeOnFail);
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

function toCheckedKeepMs(name: string, keep: boolean | number | KeepJobs | undefined): number | undefined {
  if (typeof keep === 'object') assertSupportedKeys({ given: keep, supported: KEEP_KEYS, path: `${name}.` });
  return toKeepMs(keep);
}

function checkedPriority(priority: number): number {
  if (!Number.isInteger(priority)) throw new Error('Priority should not be float');
  if (priority < 0 || priority > PRIORITY_LIMIT) {
    throw new Error(`Priority should be between 0 and ${PRIORITY_LIMIT}`);
  }
  return priority;
}

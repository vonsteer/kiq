import type { Backoff, JobOptions } from '../../types.js';
import { fromKiqBackoff, isBuiltIn, toCustomBackoff } from '../custom-backoff.js';
import { fromKeepMs, KEEP_KEYS, type KeepJobs, toKeepMs } from '../keep-jobs.js';
import { checkedJobId } from './job-id.js';
import { assertSupportedKeys, unsupported } from './unsupported.js';

export interface BackoffOptions {
  /** Any other name is for the worker's `backoffStrategy`. */
  type: 'fixed' | 'exponential' | (string & {});
  delay?: number;
  /** Between 0 and 1: the largest share of the delay to take off at random. */
  jitter?: number;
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
  const { keepCompletedMs, keepFailedMs, timeoutMs: _, backoff, ...same } = opts;
  const converted: JobsOptions = same;
  if (backoff) converted.backoff = fromKiqBackoff(backoff);
  if (keepCompletedMs !== undefined) converted.removeOnComplete = fromKeepMs(keepCompletedMs);
  if (keepFailedMs !== undefined) converted.removeOnFail = fromKeepMs(keepFailedMs);
  return converted;
}

export function toKiqBackoff(backoff: number | BackoffOptions): Backoff {
  if (typeof backoff === 'number') return { type: 'fixed', delay: backoff };
  assertSupportedKeys({ given: backoff, supported: ['type', 'delay', 'jitter'], path: 'backoff.' });
  const { type, delay = 0, jitter } = backoff;
  if (!type || typeof type !== 'string') throw unsupported(`the backoff type ${String(type)}`);
  if (!isBuiltIn(type)) return toCustomBackoff({ type, delay });
  if (jitter === undefined) return { type, delay };
  if (!(jitter >= 0 && jitter <= 1)) throw new Error('Jitter should be between 0 and 1');
  return { type, delay, jitter };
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

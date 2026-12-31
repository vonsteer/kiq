import type { BackendCapabilities, Backoff, Deduplication, JobOptions } from '../../types.js';
import { fromKiqBackoff, isBuiltIn, toCustomBackoff } from '../custom-backoff.js';
import { KEEP_KEYS, type KeepJobs, type RemoveOption, toKeepOptions, toRemoveOption } from '../keep-jobs.js';
import { checkedJobId } from './job-id.js';
import { assertSupportedKeys, unsupported } from './unsupported.js';

export interface BackoffOptions {
  /** Any other name is for the worker's `backoffStrategy`. */
  type: 'fixed' | 'exponential' | (string & {});
  delay?: number;
  /** Between 0 and 1: the largest share of the delay to take off at random. */
  jitter?: number;
}

export interface DeduplicationOptions {
  id: string;
  /** Milliseconds. If left out, the id is free again when the job finishes. */
  ttl?: number;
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
  removeOnComplete?: RemoveOption;
  removeOnFail?: RemoveOption;
  deduplication?: DeduplicationOptions;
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
  'deduplication',
];
const PRIORITY_LIMIT = 2 ** 21 - 1;

export function toKiqOptions(opts: JobsOptions, capabilities: BackendCapabilities): JobOptions {
  assertSupportedKeys({ given: opts, supported: SUPPORTED });
  const { jobId, delay, attempts, backoff, priority, removeOnComplete, removeOnFail, deduplication } = opts;
  assertKeepKeys('removeOnComplete', removeOnComplete);
  assertKeepKeys('removeOnFail', removeOnFail);
  const converted: JobOptions = {
    attempts: Math.max(attempts ?? 1, 1),
    ...toKeepOptions({ removeOnComplete, removeOnFail, capabilities }),
  };
  if (jobId) converted.jobId = checkedJobId(jobId);
  if (delay !== undefined) converted.delay = delay;
  if (backoff !== undefined) converted.backoff = toKiqBackoff(backoff);
  if (priority !== undefined) converted.priority = checkedPriority(priority);
  if (deduplication) converted.deduplication = toKiqDeduplication(deduplication);
  return converted;
}

export function fromKiqOptions(opts: JobOptions): JobsOptions {
  const { keepCompletedMs, keepFailedMs, keepCompletedCount, keepFailedCount, timeoutMs: _, ...rest } = opts;
  const { backoff, deduplication, ...same } = rest;
  const converted: JobsOptions = same;
  const removeOnComplete = toRemoveOption({ ms: keepCompletedMs, count: keepCompletedCount });
  const removeOnFail = toRemoveOption({ ms: keepFailedMs, count: keepFailedCount });
  if (backoff) converted.backoff = fromKiqBackoff(backoff);
  if (deduplication) {
    const { id, ttlMs: ttl } = deduplication;
    converted.deduplication = ttl === undefined ? { id } : { id, ttl };
  }
  if (removeOnComplete !== undefined) converted.removeOnComplete = removeOnComplete;
  if (removeOnFail !== undefined) converted.removeOnFail = removeOnFail;
  return converted;
}

/** The options as BullMQ shows them on a job that was just added. */
export function toAddedOptions(opts: JobsOptions): JobsOptions {
  const { backoff } = opts;
  const converted = backoff === undefined ? {} : { backoff: fromKiqBackoff(toKiqBackoff(backoff)) };
  return { attempts: 0, ...opts, ...converted };
}

function toKiqBackoff(backoff: number | BackoffOptions): Backoff {
  if (typeof backoff === 'number') return { type: 'fixed', delay: backoff };
  assertSupportedKeys({ given: backoff, supported: ['type', 'delay', 'jitter'], path: 'backoff.' });
  const { type, delay = 0, jitter } = backoff;
  if (!type || typeof type !== 'string') throw unsupported(`the backoff type ${String(type)}`);
  if (!isBuiltIn(type)) return toCustomBackoff({ type, delay });
  if (jitter === undefined) return { type, delay };
  if (!(jitter >= 0 && jitter <= 1)) throw new Error('Jitter should be between 0 and 1');
  return { type, delay, jitter };
}

function toKiqDeduplication(deduplication: DeduplicationOptions): Deduplication {
  assertSupportedKeys({ given: deduplication, supported: ['id', 'ttl'], path: 'deduplication.' });
  const { id, ttl } = deduplication;
  if (!id) throw new Error('Deduplication id must be provided');
  return ttl ? { id, ttlMs: ttl } : { id };
}

function assertKeepKeys(name: string, keep: RemoveOption | undefined): void {
  if (typeof keep === 'object') assertSupportedKeys({ given: keep, supported: KEEP_KEYS, path: `${name}.` });
}

function checkedPriority(priority: number): number {
  if (!Number.isInteger(priority)) throw new Error('Priority should not be float');
  if (priority < 0 || priority > PRIORITY_LIMIT) {
    throw new Error(`Priority should be between 0 and ${PRIORITY_LIMIT}`);
  }
  return priority;
}

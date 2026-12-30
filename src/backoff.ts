import type { Backoff, JobRecord } from './types.js';

export interface FailedAttempt {
  /** The number of the attempt that failed. Starts at 1. */
  attempt: number;
  backoff?: Backoff | undefined;
  error: Error;
  job: JobRecord;
}

/** Returns the milliseconds to wait before the next attempt, or -1 to fail the job now. */
export type BackoffDelay = (failed: FailedAttempt) => number | Promise<number>;

/** How long to wait after attempt number `attempt` failed. */
export function backoffDelay({ backoff, attempt }: Pick<FailedAttempt, 'attempt' | 'backoff'>): number {
  if (!backoff) return 0;
  if (backoff.type === 'custom')
    throw new Error(`this worker has no function for the backoff ${backoff.name}`);
  return backoff.type === 'fixed' ? backoff.delay : backoff.delay * 2 ** (attempt - 1);
}

/** Spreads out the retries of jobs that failed together. */
export function withJitter({ delay, jitter = 0 }: { delay: number; jitter?: number | undefined }): number {
  return Math.round(delay * (1 - Math.random() * jitter));
}

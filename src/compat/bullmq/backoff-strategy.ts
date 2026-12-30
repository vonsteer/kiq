import { backoffDelay, type FailedAttempt } from '../../backoff.js';
import type { Job } from './job.js';

/** Returns the milliseconds to wait before the next attempt, or -1 to fail the job now. */
export type BackoffStrategy = (
  attemptsMade: number,
  type: string,
  error: Error,
  job: Job,
) => number | Promise<number>;

export interface AdvancedOptions {
  /** Runs for every backoff type other than `fixed` and `exponential`. */
  backoffStrategy?: BackoffStrategy;
}

/** Asks the strategy only about custom types, as BullMQ does, and shows the wait in `job.delay`. */
export async function applyBackoff(
  failed: FailedAttempt,
  { job, strategy }: { job: Job; strategy: BackoffStrategy | undefined },
): Promise<number> {
  const { attempt, backoff, error } = failed;
  const delay =
    strategy && backoff?.type === 'custom'
      ? await strategy(attempt, backoff.name, error, job)
      : backoffDelay(failed);
  job.delay = Math.max(delay, 0);
  return delay;
}

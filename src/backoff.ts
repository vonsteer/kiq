import type { Backoff } from './types.js';

export interface FailedAttempt {
  backoff?: Backoff | undefined;
  attempt: number;
}

export type BackoffDelay = (failed: FailedAttempt) => number;

/** How long to wait after attempt number `attempt` failed. */
export function backoffDelay({ backoff, attempt }: FailedAttempt): number {
  if (!backoff) return 0;
  return backoff.type === 'fixed' ? backoff.delay : backoff.delay * 2 ** (attempt - 1);
}

import type { FailedAttempt } from '../../backoff.js';

/** Bull waits 1, 3, 7, ... times the delay, where BullMQ and kiq wait 1, 2, 4, ... times. */
export function bullBackoffDelay({ backoff, attempt }: FailedAttempt): number {
  if (!backoff) return 0;
  return backoff.type === 'fixed' ? backoff.delay : Math.round((2 ** attempt - 1) * backoff.delay);
}

import type { Backoff } from './types.js';

export type BackoffDelay = (args: { backoff?: Backoff; attempt: number }) => number;

/** How long to wait after attempt number `attempt` failed. */
export function backoffDelay({ backoff, attempt }: { backoff?: Backoff; attempt: number }): number {
  if (!backoff) return 0;
  return backoff.type === 'fixed' ? backoff.delay : backoff.delay * 2 ** (attempt - 1);
}

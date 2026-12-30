import type { JobOptions } from './types.js';

export const DEFAULT_KEEP_COMPLETED_MS = 86_400_000;
export const DEFAULT_KEEP_FAILED_MS = 604_800_000;

type FinishedState = 'completed' | 'failed';

/** When a finished job stops existing. Backends must hide it from that moment. */
export function expiryOf(args: { opts: JobOptions; state: FinishedState; finishedAt: number }): number {
  const { opts, state, finishedAt } = args;
  if (keepCountOf({ opts, state }) === 0) return finishedAt;
  const keepMs =
    state === 'completed'
      ? (opts.keepCompletedMs ?? DEFAULT_KEEP_COMPLETED_MS)
      : (opts.keepFailedMs ?? DEFAULT_KEEP_FAILED_MS);
  return finishedAt + keepMs;
}

/** How many jobs of the queue may stay in this state, the one that just finished included. */
export function keepCountOf(args: { opts: JobOptions; state: FinishedState }): number | undefined {
  return args.state === 'completed' ? args.opts.keepCompletedCount : args.opts.keepFailedCount;
}

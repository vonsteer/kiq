import type { JobOptions } from './types.js';

export const DEFAULT_KEEP_COMPLETED_MS = 86_400_000;
export const DEFAULT_KEEP_FAILED_MS = 604_800_000;

/** When a finished job stops existing. Backends must hide it from that moment. */
export function expiryOf(args: {
  opts: JobOptions;
  state: 'completed' | 'failed';
  finishedAt: number;
}): number {
  const { opts, state, finishedAt } = args;
  const keepMs =
    state === 'completed'
      ? (opts.keepCompletedMs ?? DEFAULT_KEEP_COMPLETED_MS)
      : (opts.keepFailedMs ?? DEFAULT_KEEP_FAILED_MS);
  return finishedAt + keepMs;
}

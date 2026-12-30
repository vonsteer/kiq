import type { BackendCapabilities, JobOptions } from '../types.js';

/** How long to keep finished jobs, in seconds, and how many of them. */
export interface KeepJobs {
  age?: number | undefined;
  count?: number | undefined;
}

export type RemoveOption = boolean | number | KeepJobs;

interface Retention {
  ms?: number | undefined;
  count?: number | undefined;
}

export const KEEP_KEYS = ['age', 'count'] as const;

/** Drops a count that the backend can't follow, so a drop-in works there too. */
export function toKeepOptions(args: {
  removeOnComplete: RemoveOption | undefined;
  removeOnFail: RemoveOption | undefined;
  capabilities: BackendCapabilities;
}): JobOptions {
  const completed = toRetention(args.removeOnComplete);
  const failed = toRetention(args.removeOnFail);
  const options: JobOptions = {};
  if (completed.ms !== undefined) options.keepCompletedMs = completed.ms;
  if (failed.ms !== undefined) options.keepFailedMs = failed.ms;
  if (!args.capabilities.keepCounts) return options;
  if (completed.count !== undefined) options.keepCompletedCount = completed.count;
  if (failed.count !== undefined) options.keepFailedCount = failed.count;
  return options;
}

export function toRemoveOption({ ms, count }: Retention): RemoveOption | undefined {
  if (ms === 0) return true;
  if (ms === undefined) return count;
  return count === undefined ? { age: ms / 1_000 } : { age: ms / 1_000, count };
}

/** `true` and a count of 0 remove a job at once. Without an `age`, kiq's own retention applies. */
function toRetention(keep: RemoveOption | undefined): Retention {
  if (keep === undefined || keep === false) return {};
  if (keep === true) return { ms: 0 };
  const { age, count }: KeepJobs = typeof keep === 'number' ? { count: keep } : keep;
  if (count === 0) return { ms: 0 };
  if (age !== undefined && !(age >= 0)) throw new TypeError(`age must be a number of seconds, got ${age}`);
  return { ms: age && age * 1_000, count: toCount(count) };
}

/** Bull reads a negative count as no limit. */
function toCount(count = -1): number | undefined {
  return Number.isSafeInteger(count) && count > 0 ? count : undefined;
}

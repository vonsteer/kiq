/** How long to keep finished jobs. `age` is in seconds. kiq has no limit by `count`, except 0. */
export interface KeepJobs {
  age?: number | undefined;
  count?: number | undefined;
}

export const KEEP_KEYS = ['age', 'count'] as const;

/** `true` and a count of 0 remove a job at once. Without an `age`, kiq's own retention applies. */
export function toKeepMs(keep: boolean | number | KeepJobs | undefined): number | undefined {
  if (keep === true || keep === 0) return 0;
  if (typeof keep !== 'object') return undefined;
  const { age, count } = keep;
  if (count === 0) return 0;
  if (age === undefined) return undefined;
  if (!(age >= 0)) throw new TypeError(`age must be a number of seconds, got ${age}`);
  return age * 1_000;
}

export function fromKeepMs(ms: number): boolean | KeepJobs {
  return ms === 0 || { age: ms / 1_000 };
}

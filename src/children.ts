import type { JobRef } from './types.js';

/** The `runAt` of a job that waits for its children: the last millisecond of the year 9999. */
export const AFTER_CHILDREN = 253_402_300_799_999;

/** One text for a job in any queue. */
export function refKey({ queue, id }: JobRef): string {
  return JSON.stringify([queue, id]);
}

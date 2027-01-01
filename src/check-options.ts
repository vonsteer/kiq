import { KiqUnsupportedError } from './errors.js';
import type { Backend, JobOptions } from './types.js';

/** Refuses options that the backend can't follow, before anything is stored. */
export function assertSupported(backend: Backend, opts: JobOptions): void {
  const { priority, maxDelayMs, keepCounts } = backend.capabilities;
  const refuse = (option: string): never => {
    throw new KiqUnsupportedError({ option, by: `the ${backend.name} backend` });
  };
  if (opts.priority && !priority) refuse('priority');
  if ((opts.delay ?? 0) > maxDelayMs) refuse(`delay over ${maxDelayMs} ms`);
  for (const option of ['keepCompletedCount', 'keepFailedCount'] as const) {
    if (opts[option] !== undefined && !keepCounts) refuse(option);
    assertCount(option, opts[option]);
  }
}

function assertCount(option: string, count = 0): void {
  if (Number.isSafeInteger(count) && count >= 0) return;
  throw new RangeError(`${option} must be 0 or a positive whole number, got ${count}`);
}

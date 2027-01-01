import { KiqUnsupportedError } from './errors.js';
import type { Backend, Deduplication, JobOptions } from './types.js';

/** Refuses options that the backend can't follow, before anything is stored. */
export function assertSupported(backend: Backend, opts: JobOptions): void {
  const { priority, maxDelayMs, keepCounts, deduplication } = backend.capabilities;
  const refuse = (option: string): never => {
    throw new KiqUnsupportedError({ option, by: `the ${backend.name} backend` });
  };
  if (opts.priority && !priority) refuse('priority');
  if ((opts.delay ?? 0) > maxDelayMs) refuse(`delay over ${maxDelayMs} ms`);
  for (const option of ['keepCompletedCount', 'keepFailedCount'] as const) {
    if (opts[option] !== undefined && !keepCounts) refuse(option);
    assertCount(option, opts[option]);
  }
  if (!opts.deduplication) return;
  if (!deduplication) refuse('deduplication');
  assertDeduplication(opts.deduplication);
}

function assertDeduplication({ id, ttlMs = 1 }: Deduplication): void {
  if (typeof id !== 'string' || id === '') throw new TypeError('deduplication.id must be a text');
  if (Number.isFinite(ttlMs) && ttlMs > 0) return;
  throw new RangeError(`deduplication.ttlMs must be more than 0, got ${ttlMs}`);
}

function assertCount(option: string, count = 0): void {
  if (Number.isSafeInteger(count) && count >= 0) return;
  throw new RangeError(`${option} must be 0 or a positive whole number, got ${count}`);
}

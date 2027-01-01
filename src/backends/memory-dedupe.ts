import { refKey } from '../children.js';
import type { NewJob } from '../types.js';
import type { MemoryEntry } from './memory-entry.js';

export interface MemoryDedupe {
  /** The id of the job that holds the deduplication id of `job`, if any. */
  holderOf(job: NewJob): string | undefined;
  hold(entry: MemoryEntry): void;
  /** Frees the deduplication id of a removed job, also when its time isn't over. */
  release(entry: MemoryEntry): void;
}

export function createMemoryDedupe(now: () => number): MemoryDedupe {
  const holders = new Map<string, { entry: MemoryEntry; endsAt: number | undefined }>();

  function keyOf({ queue, opts }: NewJob): string {
    return refKey({ queue, id: opts.deduplication?.id ?? '' });
  }

  return {
    holderOf(job) {
      const held = holders.get(keyOf(job));
      if (!held) return undefined;
      const { entry, endsAt } = held;
      const isHeld = endsAt === undefined ? !('finishedAt' in entry.status) : endsAt > now();
      return isHeld ? entry.job.id : undefined;
    },

    hold(entry) {
      const { deduplication } = entry.job.opts;
      if (!deduplication) return;
      const { ttlMs } = deduplication;
      holders.set(keyOf(entry.job), { entry, endsAt: ttlMs === undefined ? undefined : now() + ttlMs });
    },

    release(entry) {
      const key = keyOf(entry.job);
      if (holders.get(key)?.entry === entry) holders.delete(key);
    },
  };
}

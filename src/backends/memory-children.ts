import type { ChildStore, JobRef } from '../types.js';
import type { MemoryEntry } from './memory-entry.js';

export function createMemoryChildren(args: {
  find(ref: JobRef): MemoryEntry | undefined;
  fail(entry: MemoryEntry, error: string): void;
}): ChildStore {
  const { find, fail } = args;
  return {
    async record({ parent, child, result }) {
      const entry = find(parent);
      if (entry?.waitsFor.delete(child)) entry.childResults.set(child, structuredClone(result));
    },

    async failParent({ parent, child, error }) {
      const entry = find(parent);
      if (entry?.status.state !== 'delayed' || !entry.waitsFor.has(child)) return false;
      fail(entry, error);
      return true;
    },

    results: async (parent) => structuredClone(find(parent)?.childResults ?? new Map()),
  };
}

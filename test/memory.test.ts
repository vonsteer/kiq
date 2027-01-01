import { expect, it } from 'vitest';
import { memoryBackend } from '../src/backends/memory.js';
import type { MemoryEntry } from '../src/backends/memory-entry.js';
import { refKey } from '../src/children.js';
import { newJob, runConformance } from './conformance.js';

runConformance({
  name: 'memory',
  makeBackend: async () => {
    const entries = new Map<string, MemoryEntry>();
    return {
      backend: memoryBackend({ entries }),
      corrupt: async (ref) => {
        const entry = entries.get(refKey(ref));
        if (entry) Object.assign(entry.job, { opts: 'nope' });
      },
    };
  },
});

it('uses the injected clock', async () => {
  let now = Date.now();
  const backend = memoryBackend({ now: () => now });
  await backend.add(newJob({ queue: 'q', opts: { delay: 60_000 } }));
  expect(await backend.claim({ queue: 'q', max: 1, leaseMs: 1 })).toEqual([]);
  now += 60_001;
  expect(await backend.claim({ queue: 'q', max: 1, leaseMs: 1 })).toHaveLength(1);
});

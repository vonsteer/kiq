import { vi } from 'vitest';
import { memoryBackend } from '../src/backends/memory.js';
import { createKiq, type Kiq, type KiqOptions } from '../src/kiq.js';
import type { Worker } from '../src/worker.js';

/** A kiq on a memory backend whose workers look for jobs every 10 ms. */
export function testKiq(options: Partial<KiqOptions> = {}): Kiq {
  return createKiq({ backend: memoryBackend(), idleWait: { minMs: 10, maxMs: 10 }, ...options });
}

export function recordEvents(worker: Worker): string[] {
  const events: string[] = [];
  worker.on('active', (job) => events.push(`active ${job.attemptsMade}`));
  worker.on('completed', (_, result) => events.push(`completed ${JSON.stringify(result)}`));
  worker.on('retrying', (_, error) => events.push(`retrying ${error.message}`));
  worker.on('failed', (_, error) => events.push(`failed ${error.message}`));
  worker.on('stalled', () => events.push('stalled'));
  worker.on('error', (error) => events.push(`error ${error.message}`));
  return events;
}

export const advance = (ms: number): Promise<unknown> => vi.advanceTimersByTimeAsync(ms);
export const until = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

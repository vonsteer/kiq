import type { RateLimit } from './kiq.js';
import { sleep } from './timers.js';
import type { Backend, Lease } from './types.js';

interface LimitedClaim {
  backend: Backend;
  queue: string;
  leaseMs: number;
  limit: RateLimit;
  signal: AbortSignal;
}

/** Claims one job once the rate limit has a place for it. */
export async function claimWithinLimit(args: LimitedClaim): Promise<Lease[]> {
  const { backend, queue, leaseMs, signal } = args;
  while (!signal.aborted) {
    const [lease] = await backend.claim({ queue, max: 1, leaseMs });
    if (!lease) return [];
    const waitMs = await takePlace(lease, args);
    if (waitMs === 0) return [lease];
    await sleep(waitMs, signal);
  }
  return [];
}

async function takePlace(lease: Lease, { backend, queue, limit }: LimitedClaim): Promise<number> {
  let waitMs = -1;
  try {
    waitMs = await backend.rateLimit({ key: queue, max: limit.max, windowMs: limit.durationMs });
  } finally {
    if (waitMs !== 0) await backend.release({ lease });
  }
  return waitMs;
}

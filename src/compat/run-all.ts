import type { Kiq } from '../kiq.js';

const BATCH = 100;

/** Runs every job that is in this state when it is called. */
export async function runAllNow(args: {
  kiq: Kiq;
  queue: string;
  state: 'failed' | 'delayed';
}): Promise<void> {
  const { kiq, ...query } = args;
  const jobs = await kiq.jobs({ ...query, limit: Number.MAX_SAFE_INTEGER });
  for (let start = 0; start < jobs.length; start += BATCH) {
    await Promise.all(jobs.slice(start, start + BATCH).map((job) => kiq.handle(job).runNow()));
  }
}

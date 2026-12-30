import type { Kiq } from '../kiq.js';

/** Adds jobs in order, or at the same time on a backend that then sends them in fewer requests. */
export async function addAll<T, Added>(args: {
  kiq: Kiq;
  jobs: readonly T[];
  add(job: T): Promise<Added>;
}): Promise<Added[]> {
  const { kiq, jobs, add } = args;
  if (kiq.capabilities.batchesAdds) return Promise.all(jobs.map(add));
  const added: Added[] = [];
  for (const job of jobs) added.push(await add(job));
  return added;
}

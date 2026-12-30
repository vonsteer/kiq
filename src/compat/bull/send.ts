import { KiqUnsupportedError } from '../../errors.js';
import type { JobHandle } from '../../handle.js';
import type { Kiq } from '../../kiq.js';
import type { JobRecord, JobOptions as KiqJobOptions } from '../../types.js';
import { NO_PRIORITY } from './options.js';

export interface NewBullJob<T> {
  name: string;
  data: T;
  opts: KiqJobOptions;
  meta?: Record<string, string>;
}

/** On a backend without priorities, a job without one is sent as it is. */
export async function sendJob<T>(
  args: NewBullJob<T> & { kiq: Kiq; queue: string },
): Promise<JobHandle<unknown>> {
  const { kiq, opts, ...rest } = args;
  const job = { ...rest, data: args.data || {} };
  try {
    return await kiq.add({ ...job, opts });
  } catch (error) {
    const { priority, ...withoutPriority } = opts;
    if (priority !== NO_PRIORITY || !(error instanceof KiqUnsupportedError)) throw error;
    return kiq.add({ ...job, opts: withoutPriority });
  }
}

/** The job as `add` returns it, without reading it back. */
export function newRecord<T>(
  args: NewBullJob<T> & { queue: string; id?: string; createdAt: number },
): JobRecord {
  const { opts, createdAt } = args;
  const { delay = 0, jobId = '' } = opts;
  return {
    meta: {},
    ...args,
    id: args.id ?? jobId,
    runAt: createdAt + delay,
    attemptsMade: 0,
    stalledCount: 0,
    state: delay > 0 ? 'delayed' : 'waiting',
  };
}

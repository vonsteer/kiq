import type { Kiq } from '../../kiq.js';
import type { JobRecord, JobState } from '../../types.js';
import type { JobStatus } from './types.js';
import { unsupported } from './unsupported.js';

export type JobType = JobStatus | 'wait';
export type JobTypes = JobType | readonly JobType[];

const ALL_TYPES = 'waiting,active,completed,failed,delayed,paused';

/** Lists each type in Bull's order, applies the range to each of them, and joins the results. */
export async function listJobs(args: {
  kiq: Kiq;
  queue: string;
  types: JobTypes;
  asc: boolean;
  start?: number | undefined;
  end?: number | undefined;
}): Promise<JobRecord[]> {
  const { kiq, queue, asc, start = 0, end = -1 } = args;
  const lists = parseStates(args.types).map(async (state) => {
    const jobs = await kiq.jobs({ queue, state, limit: Number.MAX_SAFE_INTEGER });
    const oldestFirst = jobs.sort(byBullOrder);
    return inclusiveRange({ items: asc ? oldestFirst : oldestFirst.reverse(), start, end });
  });
  return (await Promise.all(lists)).flat();
}

export async function countJobs(args: { kiq: Kiq; queue: string; types: JobTypes }): Promise<number> {
  const counts = await args.kiq.counts({ queue: args.queue });
  return parseStates(args.types).reduce((sum, state) => sum + counts[state], 0);
}

function parseStates(types: JobTypes): JobState[] {
  const names = [types].flat().join(',').split(',');
  const given = names.map((name) => name.trim()).filter(Boolean);
  return (given.length > 0 ? given : ALL_TYPES.split(',')).flatMap(statesOf);
}

function statesOf(type: string): JobState[] {
  switch (type) {
    case 'wait':
      return ['waiting'];
    case 'waiting':
    case 'active':
    case 'completed':
    case 'failed':
    case 'delayed':
      return [type];
    case 'paused':
      return [];
    default:
      throw unsupported(`job type ${type}`);
  }
}

function byBullOrder(a: JobRecord, b: JobRecord): number {
  return bullScore(a) - bullScore(b) || a.runAt - b.runAt;
}

function bullScore(job: JobRecord): number {
  const { startedAt = 0, opts } = job;
  const { priority = 0 } = opts;
  switch (job.state) {
    case 'waiting':
      return priority;
    case 'delayed':
      return job.runAt;
    case 'active':
      return startedAt;
    case 'completed':
    case 'failed':
      return job.finishedAt;
  }
}

function inclusiveRange<V>(args: { items: V[]; start: number; end: number }): V[] {
  const { items, start, end } = args;
  const from = start < 0 ? Math.max(items.length + start, 0) : start;
  const last = end < 0 ? items.length + end : end;
  return items.slice(from, Math.max(last + 1, 0));
}

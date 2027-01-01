import { AFTER_CHILDREN } from '../../children.js';
import type { Kiq } from '../../kiq.js';
import type { JobRecord, JobState as KiqJobState } from '../../types.js';
import { unsupported } from './unsupported.js';

export type JobState = KiqJobState | 'prioritized' | 'waiting-children';
export type JobType = JobState | 'wait';

interface TypeQuery {
  state: KiqJobState;
  includes?: (job: JobRecord) => boolean;
  compare: (a: JobRecord, b: JobRecord) => number;
}

const ALL_TYPES: readonly JobType[] = [
  'active',
  'completed',
  'delayed',
  'failed',
  'prioritized',
  'waiting',
  'waiting-children',
];

const byRunAt: TypeQuery['compare'] = (a, b) => a.runAt - b.runAt;
const byFinish: TypeQuery['compare'] = (a, b) => finishedAt(a) - finishedAt(b);
const waiting: TypeQuery = { state: 'waiting', includes: (job) => !priorityOf(job), compare: byRunAt };

const QUERIES: Record<JobType, TypeQuery> = {
  active: { state: 'active', compare: ({ startedAt: a = 0 }, { startedAt: b = 0 }) => a - b },
  completed: { state: 'completed', compare: byFinish },
  delayed: { state: 'delayed', includes: (job) => job.runAt !== AFTER_CHILDREN, compare: byRunAt },
  failed: { state: 'failed', compare: byFinish },
  prioritized: {
    state: 'waiting',
    includes: (job) => priorityOf(job) !== 0,
    compare: (a, b) => priorityOf(a) - priorityOf(b) || byRunAt(a, b),
  },
  waiting,
  wait: waiting,
  'waiting-children': {
    state: 'delayed',
    includes: (job) => job.runAt === AFTER_CHILDREN,
    compare: byRunAt,
  },
};

/** BullMQ keeps waiting jobs with a priority apart from the others. */
export function toBullState(args: { state: KiqJobState; priority: number }): JobState {
  return args.state === 'waiting' && args.priority ? 'prioritized' : args.state;
}

/** No types means all of them. */
export function checkedTypes(types: readonly JobType[]): JobType[] {
  const unknown = types.find((type) => !Object.hasOwn(QUERIES, type));
  if (unknown !== undefined) throw unsupported(`the job type ${unknown}`);
  return [...new Set(types.length > 0 ? types : ALL_TYPES)];
}

/** Lists the jobs of one type in BullMQ's order: next to run, or first to finish, comes first. */
export async function listByType(args: { kiq: Kiq; queue: string; type: JobType }): Promise<JobRecord[]> {
  const { kiq, queue, type } = args;
  const { state, includes = () => true, compare } = QUERIES[type];
  const jobs = await kiq.jobs({ queue, state, limit: Number.MAX_SAFE_INTEGER });
  return jobs.filter(includes).sort(compare);
}

/** Jobs that wait for children count as delayed, because kiq would have to list all delayed jobs to tell. */
export async function countByType(args: {
  kiq: Kiq;
  queue: string;
  types: readonly JobType[];
}): Promise<Record<string, number>> {
  const { kiq, queue, types } = args;
  const stored = await kiq.counts({ queue });
  const needsSplit = stored.waiting > 0 && types.some((type) => QUERIES[type].state === 'waiting');
  const prioritized = needsSplit ? (await listByType({ kiq, queue, type: 'prioritized' })).length : 0;
  const plain = Math.max(stored.waiting - prioritized, 0);
  const counts = { ...stored, prioritized, waiting: plain, wait: plain, 'waiting-children': 0 };
  return Object.fromEntries(types.map((type) => [type, counts[type]]));
}

function priorityOf(job: JobRecord): number {
  return job.opts.priority ?? 0;
}

function finishedAt({
  createdAt,
  finishedAt = createdAt,
}: {
  createdAt: number;
  finishedAt?: number;
}): number {
  return finishedAt;
}

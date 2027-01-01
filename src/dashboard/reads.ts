import type { Kiq } from '../kiq.js';
import type { JobState } from '../types.js';
import { type Endpoints, forJob, forQueue, isUnsupported } from './endpoint.js';
import { jobDetail, jobSummary } from './job-view.js';
import { json, problem, type Reply } from './reply.js';

const STATES = ['waiting', 'delayed', 'active', 'completed', 'failed'] as const;
const DEFAULT_LIMIT = 50;
const MAX_LIMIT = 200;

export function createReads(args: {
  kiq: Kiq;
  queues: string[];
  allowActions: boolean;
  showData: boolean;
}): Endpoints {
  const { kiq, queues, allowActions, showData } = args;
  return {
    '/api/queues': async () => json({ allowActions, queues: await readQueues({ kiq, queues }) }),
    '/api/jobs': forQueue({ queues, run: ({ queue, query }) => listJobs({ kiq, queue, query }) }),
    '/api/job': forJob({
      queues,
      async run(ref) {
        const job = await kiq.get(ref);
        if (!job) return problem({ status: 404, error: 'unknown job' });
        return json({ job: jobDetail({ job, showData }) });
      },
    }),
  };
}

async function readQueues({ kiq, queues }: { kiq: Kiq; queues: string[] }): Promise<object[]> {
  const paused = await kiq.pausedQueues();
  const rows = queues.map(async (name) => ({
    name,
    counts: await countIfTracked({ kiq, queue: name }),
    paused: paused.includes(name),
  }));
  return Promise.all(rows);
}

async function countIfTracked(args: { kiq: Kiq; queue: string }): Promise<Record<JobState, number> | null> {
  const { kiq, queue } = args;
  try {
    return await kiq.counts({ queue });
  } catch (error) {
    if (isUnsupported(error)) return null;
    throw error;
  }
}

async function listJobs(args: { kiq: Kiq; queue: string; query: URLSearchParams }): Promise<Reply> {
  const { kiq, queue, query } = args;
  const state = STATES.find((known) => known === query.get('state'));
  if (!state) return problem({ status: 400, error: 'invalid state' });
  const limit = Number(query.get('limit') ?? DEFAULT_LIMIT);
  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_LIMIT) {
    return problem({ status: 400, error: 'invalid limit' });
  }
  const jobs = await kiq.jobs({ queue, state, limit });
  return json({ jobs: jobs.map(jobSummary) });
}

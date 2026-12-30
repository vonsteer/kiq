import type { JobRecord } from '../types.js';

/** The fields of a job that can't hold its payload. */
export function jobSummary(job: JobRecord): object {
  return {
    id: job.id,
    name: job.name,
    state: job.state,
    attemptsMade: job.attemptsMade,
    attempts: job.opts.attempts ?? 1,
    createdAt: job.createdAt,
    runAt: job.runAt,
    startedAt: job.startedAt,
    finishedAt: 'finishedAt' in job ? job.finishedAt : undefined,
    error: job.state === 'failed' ? job.error : job.lastError,
  };
}

export function jobDetail({ job, showData }: { job: JobRecord; showData: boolean }): object {
  const detail = { ...jobSummary(job), priority: job.opts.priority, stalledCount: job.stalledCount };
  if (!showData) return detail;
  const result = job.state === 'completed' ? job.result : undefined;
  return { ...detail, data: job.data, progress: job.progress, result, meta: job.meta };
}

import { decodeJob } from '../codec.js';
import type { JobProgress, JobRecord, JobStatus, NewJob } from '../types.js';

export interface MemoryEntry {
  job: NewJob & JobProgress;
  status: JobStatus;
  sequence: number;
  token?: string;
  leaseUntil: number;
  expiresAt: number;
  waitsFor: Set<string>;
  childResults: Map<string, unknown>;
}

export function isPending(entry: MemoryEntry): boolean {
  return entry.status.state === 'waiting' || entry.status.state === 'delayed';
}

/** A failed job starts over with all its attempts. */
export function makeDue(entry: MemoryEntry, now: number): void {
  if (entry.status.state === 'failed') {
    Object.assign(entry.job, { attemptsMade: 0, stalledCount: 0 });
    entry.status = { state: 'waiting' };
  } else {
    entry.status = { ...entry.status, state: 'waiting' };
  }
  entry.job.runAt = now;
  entry.expiresAt = Number.POSITIVE_INFINITY;
}

export function byAge(a: MemoryEntry, b: MemoryEntry): number {
  return a.job.createdAt - b.job.createdAt || a.sequence - b.sequence;
}

export function byClaimOrder(a: MemoryEntry, b: MemoryEntry): number {
  const priority = (a.job.opts.priority ?? 0) - (b.job.opts.priority ?? 0);
  return priority || a.job.runAt - b.job.runAt || byAge(a, b);
}

export function byLastFinished(a: MemoryEntry, b: MemoryEntry): number {
  return finishedAt(b) - finishedAt(a) || byAge(b, a);
}

export function toRecord({ job, status }: MemoryEntry): JobRecord {
  const error = 'lastError' in status ? { error: status.lastError } : {};
  return decodeJob(structuredClone({ ...job, ...status, ...error }));
}

function finishedAt({ status }: MemoryEntry): number {
  return Number('finishedAt' in status && status.finishedAt);
}

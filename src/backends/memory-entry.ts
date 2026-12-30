import { decodeJob } from '../codec.js';
import type { JobProgress, JobRecord, JobRef, JobStatus, NewJob } from '../types.js';

export interface MemoryEntry {
  job: NewJob & JobProgress;
  status: JobStatus;
  sequence: number;
  token?: string;
  leaseUntil: number;
  expiresAt: number;
}

/** The Map key of a job in `entries`. */
export function memoryKey({ queue, id }: JobRef): string {
  return JSON.stringify([queue, id]);
}

export function isPending(entry: MemoryEntry): boolean {
  return entry.status.state === 'waiting' || entry.status.state === 'delayed';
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

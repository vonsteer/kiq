import type { AddResult, JobChange, JobRecord, JobRef, Lease, NewJob } from '../../types.js';
import type { Delivery } from './lane.js';
import type { Rows } from './rows.js';

/** Where the state of a job lives. `light` keeps it in the message, and `tracked` in a DynamoDB row. */
export interface Mode {
  add(job: NewJob): Promise<AddResult>;
  /** Returns nothing if this message may not run the job. */
  open(delivery: Delivery): Promise<Lease | null>;
  /** Whether the message no longer holds what the next attempt needs. */
  hasChanged(lease: Lease): boolean;
  /** Ends an attempt whose message stays in the queue for the next one. */
  postpone(args: { lease: Lease; retry: Retry }): Promise<boolean>;
  /** Sends a message for the next run. Without `retry`, the attempt is given back. */
  resend(args: { lease: Lease; delivery: Delivery; retry?: Retry }): Promise<boolean>;
  update(args: { lease: Lease; change: JobChange }): Promise<boolean>;
  complete(args: { lease: Lease; result: unknown }): Promise<boolean>;
  fail(args: { lease: Lease; error: string }): Promise<boolean>;
  runNow(args: { ref: JobRef; rows: Rows }): Promise<boolean>;
}

export interface Retry {
  error: string;
  runAt: number;
}

/**
 * The job in a message, with the receives that SQS counted since it was sent. A failure and a crash look
 * the same there, but a job that fails its last attempt doesn't come back. So more receives are crashes.
 */
export function withReceives({ job, receives }: { job: JobRecord; receives: number }): JobRecord {
  const attemptsMade = job.attemptsMade + receives;
  const crashes = attemptsMade - Math.max(job.opts.attempts ?? 1, 1);
  return { ...job, attemptsMade, stalledCount: Math.max(job.stalledCount, crashes) };
}

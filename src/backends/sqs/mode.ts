import type { AddResult, JobChange, JobRecord, JobRef, Lease, NewJob } from '../../types.js';
import type { Delivery } from './lane.js';
import type { Rows } from './rows.js';

/** Where the state of a job lives. `light` keeps it in the message, and `tracked` in a DynamoDB row. */
export interface Mode {
  add(job: NewJob): Promise<AddResult>;
  /** Returns nothing if this message may not run the job. */
  open(delivery: Delivery): Promise<Lease | null>;
  /** Sends the message for the next run. Without `retry`, the attempt is given back. */
  requeue(args: { lease: Lease; dedupeKey: string; retry?: Retry }): Promise<boolean>;
  update(args: { lease: Lease; change: JobChange }): Promise<boolean>;
  complete(args: { lease: Lease; result: unknown }): Promise<boolean>;
  fail(args: { lease: Lease; error: string }): Promise<boolean>;
  runNow(args: { ref: JobRef; rows: Rows }): Promise<boolean>;
}

export interface Retry {
  error: string;
  runAt: number;
}

/** The job in a message, with the receives that SQS counted since it was sent. */
export function withReceives({ job, receives }: { job: JobRecord; receives: number }): JobRecord {
  return {
    ...job,
    attemptsMade: job.attemptsMade + receives,
    stalledCount: job.stalledCount + receives - 1,
  };
}

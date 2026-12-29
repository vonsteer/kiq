export type JobState = 'waiting' | 'delayed' | 'active' | 'completed' | 'failed';

export interface Backoff {
  type: 'fixed' | 'exponential';
  delay: number;
}

/** Options for one job. Times are in milliseconds, and a lower priority runs first. */
export interface JobOptions {
  jobId?: string;
  delay?: number;
  attempts?: number;
  backoff?: Backoff;
  priority?: number;
  timeoutMs?: number;
  keepCompletedMs?: number;
  keepFailedMs?: number;
}

/** A job as the producer sends it. */
export interface NewJob<D = unknown> {
  id: string;
  queue: string;
  name: string;
  data: D;
  meta: Readonly<Record<string, string>>;
  opts: JobOptions;
  runAt: number;
  createdAt: number;
}

/** What a backend adds to a job while it moves through the queue. */
export interface JobProgress {
  attemptsMade: number;
  stalledCount: number;
  startedAt?: number;
}

export type JobStatus<R = unknown> =
  | { state: 'waiting' | 'delayed' | 'active'; lastError?: string }
  | { state: 'completed'; finishedAt: number; result: R; lastError?: string }
  | { state: 'failed'; finishedAt: number; error: string };

export type JobRecord<D = unknown, R = unknown> = NewJob<D> & JobProgress & JobStatus<R>;

/** The right to run a job. `stalled` is true when an earlier lease on it ran out. */
export interface Lease<D = unknown> {
  readonly job: JobRecord<D>;
  readonly token: string;
  readonly stalled: boolean;
}

export interface BackendCapabilities {
  priority: boolean;
  maxDelayMs: number;
  maxPayloadBytes: number;
}

export interface JobRef {
  queue: string;
  id: string;
}

export interface AddResult {
  id: string;
  created: boolean;
}

/** Stores jobs and hands them out. `test/conformance.ts` defines how every method behaves. */
export interface Backend {
  readonly name: string;
  readonly capabilities: BackendCapabilities;
  add(job: NewJob): Promise<AddResult>;
  claim(args: { queue: string; max: number; leaseMs: number; signal?: AbortSignal }): Promise<Lease[]>;
  extend(args: { lease: Lease; leaseMs: number }): Promise<boolean>;
  complete(args: { lease: Lease; result: unknown }): Promise<boolean>;
  retry(args: { lease: Lease; error: string; runAt: number }): Promise<boolean>;
  fail(args: { lease: Lease; error: string }): Promise<boolean>;
  release(args: { lease: Lease }): Promise<boolean>;
  remove(ref: JobRef): Promise<boolean>;
  get(ref: JobRef): Promise<JobRecord | null>;
  list(args: { queue: string; state: JobState; limit: number }): Promise<JobRecord[]>;
  counts(args: { queue: string }): Promise<Record<JobState, number>>;
  rateLimit(args: { key: string; max: number; windowMs: number }): Promise<number>;
  close(): Promise<void>;
}

/** Keeps payloads that are too big for the backend. */
export interface PayloadStore {
  readonly thresholdBytes: number;
  put(args: { key: string; body: string }): Promise<void>;
  get(args: { key: string }): Promise<string>;
}

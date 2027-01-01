export type JobState = 'waiting' | 'delayed' | 'active' | 'completed' | 'failed';

export interface BuiltInBackoff {
  type: 'fixed' | 'exponential';
  delay: number;
  /** Between 0 and 1: the largest share of the delay to take off at random. */
  jitter?: number;
}

/** A backoff that the worker's `backoffDelay` function works out. */
export interface CustomBackoff {
  type: 'custom';
  /** Tells the function which rule to use. */
  name: string;
  delay?: number;
  /** Anything else the function needs. Has to survive JSON. */
  options?: unknown;
  jitter?: never;
}

export type Backoff = BuiltInBackoff | CustomBackoff;

/** Makes `add` return the job that already holds `id` in the queue, and store nothing. */
export interface Deduplication {
  id: string;
  /** Holds the id for this long. If left out, until the job completes, fails for good or is removed. */
  ttlMs?: number;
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
  /** After this job completes, only the newest completed jobs of the queue stay, this many. */
  keepCompletedCount?: number;
  /** The same for failed jobs. */
  keepFailedCount?: number;
  deduplication?: Deduplication;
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
  /** The job of a flow that waits for this one. */
  parent?: JobRef;
  /** The jobs of a flow that this one waits for. */
  children?: ChildRef[];
}

/** What a backend adds to a job while it moves through the queue. */
export interface JobProgress {
  attemptsMade: number;
  stalledCount: number;
  startedAt?: number;
  /** What the handler last passed to `ctx.updateProgress`. It survives retries. */
  progress?: unknown;
}

/** What a handler can change about the job it runs. */
export type JobChange = { data: unknown } | { progress: unknown };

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
  /** Adds that run at the same time share a request. */
  batchesAdds?: boolean;
  /** Follows `keepCompletedCount` and `keepFailedCount`. */
  keepCounts?: boolean;
  deduplication?: boolean;
  /** Has `events`, which `createKiq({ events: true })` needs. */
  events?: boolean;
  /** Has `children`, which `kiq.flow()` needs. */
  flows?: boolean;
}

export interface JobRef {
  queue: string;
  id: string;
}

export interface ChildRef extends JobRef {
  name: string;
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
  claim(args: { queue: string; max: number; leaseMs: number }): Promise<Lease[]>;
  extend(args: { lease: Lease; leaseMs: number }): Promise<boolean>;
  update(args: { lease: Lease; change: JobChange }): Promise<boolean>;
  complete(args: { lease: Lease; result: unknown }): Promise<boolean>;
  retry(args: { lease: Lease; error: string; runAt: number }): Promise<boolean>;
  fail(args: { lease: Lease; error: string }): Promise<boolean>;
  release(args: { lease: Lease }): Promise<boolean>;
  remove(ref: JobRef): Promise<boolean>;
  /**
   * Makes a waiting, delayed or failed job due, unless it waits for children. A failed one starts over with all
   * its attempts. With `afterChildren`, only a job whose children just got done.
   */
  runNow(ref: JobRef & { afterChildren?: boolean }): Promise<boolean>;
  get(ref: JobRef): Promise<JobRecord | null>;
  list(args: { queue: string; state: JobState; limit: number }): Promise<JobRecord[]>;
  counts(args: { queue: string }): Promise<Record<JobState, number>>;
  rateLimit(args: { key: string; max: number; windowMs: number }): Promise<number>;
  setPaused(args: { queue: string; paused: boolean }): Promise<void>;
  /** Every queue that is paused. Workers ask for this every few seconds. */
  pausedQueues(): Promise<string[]>;
  /** When the first waiting or delayed job may start, or `Infinity` without one. Left out if `watch` always tells. */
  nextRunAt?(args: { queue: string }): Promise<number>;
  watch(args: { queue: string }): Watcher;
  readonly events?: EventBus;
  readonly children?: ChildStore;
  close(): Promise<void>;
}

/** Keeps what the children of a job returned, for as long as the job. `child` is the `refKey` of a child. */
export interface ChildStore {
  /** Keeps the first result of a child that its parent waits for. */
  record(args: { parent: JobRef; child: string; result: unknown }): Promise<void>;
  /** Fails a parent that still waits for this child. */
  failParent(args: { parent: JobRecord; child: string; error: string }): Promise<boolean>;
  results(parent: JobRef): Promise<Map<string, unknown>>;
}

/** Waits for jobs on one queue. Wake-ups can get lost or come without a job, so workers also poll. */
export interface Watcher {
  /** Resolves with true when there may be a job for one of `max` free places, or false after `ms`. */
  wait(args: { max: number; ms: number; signal: AbortSignal }): Promise<boolean>;
  close(): Promise<void>;
}

/** Tells workers in every process that a queue has a new job. */
export interface WakeUp {
  /** Never rejects, because the job is already stored. */
  ring(args: { queue: string }): Promise<void>;
  watch(args: { queue: string }): Watcher;
}

interface JobEventFields {
  id: string;
  queue: string;
  name: string;
}

export interface FailureEvent extends JobEventFields {
  type: 'failed' | 'retrying';
  /** The first 1,000 characters of the message. */
  error: string;
}

export interface StepEvent extends JobEventFields {
  type: 'active' | 'completed' | 'stalled' | 'progress';
}

/** What a worker in some process did with a job. Never has the data, the result or the progress. */
export type JobEvent = StepEvent | FailureEvent;

/** Sends messages to every process that listens to a queue. Nothing is stored, so messages can get lost. */
export interface EventBus {
  publish(args: { queue: string; message: string }): Promise<void>;
  /** `onLost` runs once if messages stop coming after `ready`. They don't come back by themselves. */
  subscribe(args: { queue: string; onMessage: (message: string) => void; onLost: () => void }): Subscription;
}

export interface Subscription {
  /** Rejects if it can't listen. */
  readonly ready: Promise<void>;
  close(): void;
}

/** Keeps payloads that are too big for the backend. */
export interface PayloadStore {
  readonly thresholdBytes: number;
  put(args: { key: string; body: string }): Promise<void>;
  get(args: { key: string }): Promise<string>;
}

import type { Kiq } from '../../kiq.js';
import type { KeepJobs as KeepJobsOptions } from '../keep-jobs.js';
import type { Untyped } from '../untyped.js';
import type { Job } from './job.js';

export type { KeepJobsOptions };

export type JobId = number | string;

export type JobStatus = 'completed' | 'waiting' | 'active' | 'delayed' | 'failed' | 'paused';

export interface JobCounts {
  active: number;
  completed: number;
  failed: number;
  delayed: number;
  waiting: number;
  paused: number;
}

export interface BackoffOptions {
  /** `fixed`, `exponential`, or the name of one of the `backoffStrategies`. */
  type: string;
  delay?: number | undefined;
  /** Passed to the strategy. Only for a custom `type`. */
  options?: Untyped;
}

/** Returns the milliseconds to wait before the next attempt, or -1 to fail the job now. */
export type BackoffStrategy = (
  attemptsMade: number,
  error: Error,
  options?: Untyped,
) => number | Promise<number>;

export type BackoffStrategies = Record<string, BackoffStrategy>;

export interface CronRepeatOptions {
  cron: string;
  tz?: string | undefined;
}

export interface EveryRepeatOptions {
  every: number;
}

export type RepeatOptions = CronRepeatOptions | EveryRepeatOptions;

export interface JobOptions {
  priority?: number | undefined;
  delay?: number | undefined;
  attempts?: number | undefined;
  repeat?: RepeatOptions | undefined;
  backoff?: number | BackoffOptions | undefined;
  timeout?: number | undefined;
  jobId?: JobId | undefined;
  removeOnComplete?: boolean | number | KeepJobsOptions | undefined;
  removeOnFail?: boolean | number | KeepJobsOptions | undefined;
}

export interface BulkJob<T = Untyped> {
  name?: string | undefined;
  data: T;
  opts?: Omit<JobOptions, 'repeat'> | undefined;
}

export interface RateLimiter {
  max: number;
  duration: number;
}

/** Only `lockDuration`, `maxStalledCount` and `backoffStrategies` have an effect. */
export interface AdvancedSettings {
  lockDuration?: number | undefined;
  maxStalledCount?: number | undefined;
  backoffStrategies?: BackoffStrategies | undefined;
  lockRenewTime?: number | undefined;
  stalledInterval?: number | undefined;
  guardInterval?: number | undefined;
  retryProcessDelay?: number | undefined;
  drainDelay?: number | undefined;
}

export interface QueueOptions {
  kiq: Kiq;
  limiter?: RateLimiter | undefined;
  defaultJobOptions?: JobOptions | undefined;
  settings?: AdvancedSettings | undefined;
  /** Accepted without effect. */
  prefix?: string | undefined;
}

export type DoneCallback = (error?: Error | null, value?: unknown) => void;
export type ProcessCallbackFunction<T = Untyped> = (job: Job<T>, done: DoneCallback) => void;
export type ProcessPromiseFunction<T = Untyped> = (job: Job<T>) => Promise<unknown>;
export type ProcessFunction<T = Untyped> = (job: Job<T>, done: DoneCallback) => unknown;

export type AddArgs<T> =
  [data: T, opts?: JobOptions | undefined] | [name: string, data: T, opts?: JobOptions | undefined];

export type ProcessArgs<T> =
  | [handler: ProcessFunction<T>]
  | [nameOrConcurrency: string | number, handler: ProcessFunction<T>]
  | [name: string, concurrency: number, handler: ProcessFunction<T>];

type RepeatRef = RepeatOptions & { jobId?: JobId | undefined };

export type RemoveRepeatableArgs = [repeat: RepeatRef] | [name: string, repeat: RepeatRef];

export interface QueueEvents<T> {
  active: [job: Job<T>, jobPromise: Promise<unknown>, previous: 'waiting'];
  completed: [job: Job<T>, result: unknown, previous: 'active'];
  failed: [job: Job<T>, error: Error, previous: 'active'];
  stalled: [job: Job<T>];
  progress: [job: Job<T>, progress: Untyped];
  'global:active': [jobId: string, previous: 'waiting'];
  /** kiq doesn't send the result to other processes, so it is `undefined`. */
  'global:completed': [jobId: string, result: undefined, previous: 'active'];
  'global:failed': [jobId: string, error: string, previous: 'active'];
  'global:stalled': [jobId: string];
  'global:progress': [jobId: string];
  waiting: [jobId: string, previous: null];
  error: [error: Error];
  paused: [];
  resumed: [];
  close: [];
  newListener: [event: string | symbol, listener: unknown];
}

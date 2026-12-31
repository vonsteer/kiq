import type { ChildResult } from './flows.js';
import type { JobHandle } from './handle.js';
import type { JobOptions, JobRecord } from './types.js';

/** Where kiq writes logs. `console` fits. */
export interface Logger {
  debug(...args: unknown[]): void;
  info(...args: unknown[]): void;
  warn(...args: unknown[]): void;
  error(...args: unknown[]): void;
}

export interface Ctx {
  readonly job: JobRecord;
  /** Starts at 1. */
  readonly attempt: number;
  /** Aborts at `timeoutMs`, on shutdown, and when another worker took the job over. */
  readonly signal: AbortSignal;
  readonly log: Logger;
  /** Replaces the data of the job, for this attempt and the next ones. */
  updateData(data: unknown): Promise<void>;
  /** Stores a value in `job.progress`, which the next attempt can read. */
  updateProgress(progress: unknown): Promise<void>;
  /** What the children of this job in a flow returned, in the order they were given. */
  childResults(): Promise<ChildResult[]>;
  /** The job gets no more attempts if this one fails. */
  discard(): void;
}

export type Handler<D, R> = (data: D, ctx: Ctx) => Promise<R> | R;

export interface TaskOptions extends Omit<JobOptions, 'jobId' | 'delay'> {
  queue?: string;
}

export interface Task<D, R> {
  readonly name: string;
  readonly queue: string;
  readonly options: JobOptions;
  /** Sends a job for this task. */
  kiq(data: D, opts?: JobOptions): Promise<JobHandle<R>>;
}

/** A handler whose payload type has been erased, so tasks of any type fit in one registry. */
export interface RegisteredTask {
  handler(data: unknown, ctx: Ctx): Promise<unknown> | unknown;
}

const DEFAULT_OPTIONS: JobOptions = { attempts: 1 };

/** Later options win. An `undefined` option counts as not given. */
export function mergeOptions(...layers: JobOptions[]): JobOptions {
  const given = layers.flatMap((layer) => Object.entries(layer)).filter(([, value]) => value !== undefined);
  return { ...DEFAULT_OPTIONS, ...Object.fromEntries(given) };
}

import type { Ctx } from './task.js';
import type { AddResult, JobRecord, NewJob } from './types.js';

/** Wraps sending and running a job. Set `job.meta` in `send` to pass headers to `run`. */
export interface Middleware {
  send?(job: NewJob, next: () => Promise<AddResult>): Promise<AddResult>;
  run?(job: JobRecord, ctx: Ctx, next: () => Promise<unknown>): Promise<unknown>;
}

type Layer<T> = (next: () => Promise<T>) => Promise<T>;

export function sendThrough(
  middleware: readonly Middleware[],
  job: NewJob,
  send: () => Promise<AddResult>,
): Promise<AddResult> {
  return callThrough(
    middleware.map((layer) => (next) => layer.send?.(job, next) ?? next()),
    send,
  );
}

export function runThrough(
  middleware: readonly Middleware[],
  ctx: Ctx,
  run: () => Promise<unknown>,
): Promise<unknown> {
  return callThrough(
    middleware.map((layer) => (next) => layer.run?.(ctx.job, ctx, next) ?? next()),
    run,
  );
}

function callThrough<T>(layers: Layer<T>[], innermost: () => Promise<T>): Promise<T> {
  const outermost = layers.reduceRight<() => Promise<T>>((next, layer) => () => layer(next), innermost);
  return outermost();
}

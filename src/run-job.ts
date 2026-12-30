import { type BackoffDelay, withJitter } from './backoff.js';
import { KiqPayloadTooLargeError, KiqTimeoutError, UnrecoverableError } from './errors.js';
import { createJobChanges } from './job-changes.js';
import { type Middleware, runThrough } from './middleware.js';
import { jsonBytes, type Payloads } from './payload.js';
import type { Ctx, Logger, RegisteredTask } from './task.js';
import { startTimer } from './timers.js';
import type { Backend, JobRecord, Lease } from './types.js';

export type Outcome =
  | { kind: 'completed'; stored: unknown; result: unknown }
  | { kind: 'retry'; error: Error; runAt: number }
  | { kind: 'failed'; error: Error }
  | { kind: 'released' }
  | { kind: 'lost' };

export interface RunJobArgs {
  lease: Lease;
  task: RegisteredTask;
  attempt: number;
  leaseMs: number;
  backoffDelay: BackoffDelay;
  shutdown: AbortSignal;
  backend: Backend;
  payloads: Payloads;
  middleware: readonly Middleware[];
  log: Logger;
  onActive: (job: JobRecord) => void;
  onProgress: (progress: unknown) => void;
  onError: (error: unknown) => void;
}

/** The job is no longer ours to finish, because we are shutting down or another worker has it. */
class LeaseEndedError extends Error {
  constructor(readonly kind: 'released' | 'lost') {
    super(kind === 'lost' ? 'another worker took this job over' : 'the worker is shutting down');
  }
}

/** Runs the handler while keeping the lease alive, and says what should happen to the job. */
export async function runJob(args: RunJobArgs): Promise<Outcome> {
  const { lease, payloads } = args;
  const controller = new AbortController();
  let isDiscarded = false;
  const discard = (): void => {
    isDiscarded = true;
  };
  const stopWatching = watchLease(args, controller);
  try {
    const result = await Promise.race([
      runHandler({ ...args, discard, signal: controller.signal }),
      rejectOnAbort(controller.signal),
    ]);
    const usedBytes = jsonBytes([lease.job.data, lease.job.progress]);
    const stored = await payloads.offload({ ref: lease.job, value: result, usedBytes });
    return { kind: 'completed', stored, result };
  } catch (error) {
    const thrown = controller.signal.aborted ? controller.signal.reason : error;
    return outcomeOf({ ...args, thrown, isDiscarded });
  } finally {
    stopWatching();
  }
}

async function runHandler(args: RunJobArgs & Pick<Ctx, 'signal' | 'discard'>): Promise<unknown> {
  const { signal, attempt, log, discard } = args;
  const job = await args.payloads.loadRecord(args.lease.job);
  signal.throwIfAborted();
  const ctx: Ctx = { job, attempt, signal, log, discard, ...createJobChanges({ ...args, job }) };
  args.onActive(job);
  return runThrough(args.middleware, ctx, async () => args.task.handler(job.data, ctx));
}

function watchLease(args: RunJobArgs, controller: AbortController): () => void {
  const { lease, leaseMs, backend, shutdown } = args;
  const { timeoutMs } = lease.job.opts;
  const extend = (): void => {
    backend.extend({ lease, leaseMs }).then((held) => {
      if (!held) controller.abort(new LeaseEndedError('lost'));
    }, args.onError);
  };
  const onShutdown = (): void => controller.abort(new LeaseEndedError('released'));
  const onTimeout = (): void => controller.abort(new KiqTimeoutError(`job timed out after ${timeoutMs} ms`));

  const heartbeat = setInterval(extend, leaseMs / 2);
  const timeout = timeoutMs ? startTimer(onTimeout, timeoutMs) : undefined;
  if (shutdown.aborted) onShutdown();
  shutdown.addEventListener('abort', onShutdown, { once: true });
  return () => {
    clearInterval(heartbeat);
    clearTimeout(timeout);
    shutdown.removeEventListener('abort', onShutdown);
  };
}

function rejectOnAbort(signal: AbortSignal): Promise<never> {
  return new Promise((_, reject) => {
    if (signal.aborted) reject(signal.reason);
    signal.addEventListener('abort', () => reject(signal.reason), { once: true });
  });
}

function outcomeOf(args: RunJobArgs & { thrown: unknown; isDiscarded: boolean }): Outcome {
  const { thrown, isDiscarded, lease, attempt, backoffDelay } = args;
  if (thrown instanceof LeaseEndedError) return { kind: thrown.kind };
  const error = toError(thrown);
  const { attempts = 1, backoff } = lease.job.opts;
  if (isDiscarded || isFinal(error) || attempt >= attempts) return { kind: 'failed', error };
  const delay = backoffDelay({ attempt, backoff });
  return { kind: 'retry', error, runAt: Date.now() + withJitter({ delay, jitter: backoff?.jitter }) };
}

function isFinal(error: Error): boolean {
  return (
    error instanceof UnrecoverableError ||
    error instanceof KiqPayloadTooLargeError ||
    error.name === 'UnrecoverableError'
  );
}

export function toError(thrown: unknown): Error {
  return thrown instanceof Error ? thrown : new Error(String(thrown));
}

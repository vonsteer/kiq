import { type BackoffDelay, withJitter } from './backoff.js';
import { KiqPayloadTooLargeError, KiqTimeoutError, UnrecoverableError } from './errors.js';
import type { ChildResult, Flows } from './flows.js';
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
  flows: Flows;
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
  const { lease, payloads, flows } = args;
  let { job } = lease;
  const onActive = (loaded: JobRecord): void => {
    job = loaded;
    args.onActive(loaded);
  };
  const controller = new AbortController();
  let isDiscarded = false;
  const discard = (): void => {
    isDiscarded = true;
  };
  const stopWatching = watchLease(args, controller);
  try {
    const result = await Promise.race([
      runHandler({ ...args, onActive, discard, signal: controller.signal }),
      rejectOnAbort(controller.signal),
    ]);
    const usedBytes = jsonBytes([lease.job.data, lease.job.progress]);
    const stored = await payloads.offload({ ref: lease.job, value: result, usedBytes });
    await flows.completed({ job: lease.job, result: stored });
    return { kind: 'completed', stored, result };
  } catch (error) {
    const thrown = controller.signal.aborted ? controller.signal.reason : error;
    return await outcomeOf({ ...args, job, thrown, isDiscarded });
  } finally {
    stopWatching();
  }
}

async function runHandler(args: RunJobArgs & Pick<Ctx, 'signal' | 'discard'>): Promise<unknown> {
  const { signal, attempt, log, discard, flows } = args;
  const job = await args.payloads.loadRecord(args.lease.job);
  signal.throwIfAborted();
  const childResults = (): Promise<ChildResult[]> => flows.results(job);
  const ctx: Ctx = {
    ...{ job, attempt, signal, log, discard, childResults },
    ...createJobChanges({ ...args, job }),
  };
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

async function outcomeOf(
  args: RunJobArgs & { job: JobRecord; thrown: unknown; isDiscarded: boolean },
): Promise<Outcome> {
  const { thrown, isDiscarded, lease, attempt } = args;
  if (thrown instanceof LeaseEndedError) return { kind: thrown.kind };
  const error = toError(thrown);
  const { attempts = 1 } = lease.job.opts;
  if (isDiscarded || isFinal(error) || attempt >= attempts) return { kind: 'failed', error };
  return retryOrFail({ ...args, error });
}

async function retryOrFail(
  args: Pick<RunJobArgs, 'attempt' | 'backoffDelay'> & { job: JobRecord; error: Error },
): Promise<Outcome> {
  const { attempt, job, error } = args;
  const { backoff } = job.opts;
  try {
    const delay = await args.backoffDelay({ attempt, backoff, error, job });
    if (delay === -1) return { kind: 'failed', error };
    if (!Number.isFinite(delay)) throw new TypeError(`the backoff function returned ${delay}`);
    const wait = withJitter({ delay: Math.max(delay, 0), jitter: backoff?.jitter });
    return { kind: 'retry', error, runAt: Date.now() + wait };
  } catch (thrown) {
    const reason = `${error.message} (not retried: ${toError(thrown).message})`;
    return { kind: 'failed', error: new Error(reason, { cause: error }) };
  }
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

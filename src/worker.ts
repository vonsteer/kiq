import { EventEmitter } from 'node:events';
import { type BackoffDelay, backoffDelay } from './backoff.js';
import { createIdle } from './idle.js';
import type { KiqRuntime, RateLimit } from './kiq.js';
import { type Outcome, runJob, toError } from './run-job.js';
import type { Handler, RegisteredTask } from './task.js';
import { sleep } from './timers.js';
import type { JobRecord, Lease } from './types.js';

export interface WorkerOptions {
  /** Every queue that has a task when the worker starts, if left out. */
  queues?: string[];
  /** Jobs that run at once, per queue. */
  concurrency: number;
  /** How long a job stays ours if this process dies. */
  leaseMs?: number;
  /** When set, a stall doesn't use an attempt, and a job that stalls more often than this fails. */
  maxStalledCount?: number;
  /** Runs every job on these queues, in place of the registered tasks. */
  handler?: Handler<unknown, unknown>;
  /** Replaces the way kiq turns `backoff` into a wait. */
  backoffDelay?: BackoffDelay;
}

export interface WorkerEvents {
  active: [job: JobRecord];
  completed: [job: JobRecord, result: unknown];
  /** An attempt failed and another one will follow. */
  retrying: [job: JobRecord, error: Error];
  failed: [job: JobRecord, error: Error];
  stalled: [job: JobRecord];
  error: [error: Error];
}

const DEFAULT_LEASE_MS = 30_000;

/** Claims jobs and runs them. Create one with `kiq.worker()`. */
export class Worker extends EventEmitter<WorkerEvents> {
  readonly #runtime: KiqRuntime;
  readonly #options: WorkerOptions;
  readonly #leaseMs: number;
  readonly #closing: AbortController = new AbortController();
  readonly #shutdown: AbortController = new AbortController();
  readonly #running: Set<Promise<void>> = new Set();
  #loops: Promise<void>[] = [];
  #started = false;
  #closed: Promise<void> | undefined;

  constructor(runtime: KiqRuntime, options: WorkerOptions) {
    super();
    if (!(options.concurrency >= 1)) throw new RangeError('concurrency must be at least 1');
    this.#runtime = runtime;
    this.#options = options;
    this.#leaseMs = options.leaseMs ?? DEFAULT_LEASE_MS;
  }

  async start(): Promise<void> {
    if (this.#started) return;
    this.#started = true;
    this.#runtime.scheduler.start();
    const queues = this.#options.queues ?? this.#runtime.tasks.queues();
    this.#loops = [...new Set(queues)].map((queue) => this.#consume(queue));
  }

  /** Stops claiming, waits for running jobs, then gives back the ones still running after `timeoutMs`. */
  close(timeoutMs = 30_000): Promise<void> {
    this.#closed ??= this.#close(timeoutMs);
    return this.#closed;
  }

  async #close(timeoutMs: number): Promise<void> {
    this.#closing.abort();
    const finished = new AbortController();
    const drained = this.#drain().finally(() => finished.abort());
    await Promise.race([drained, sleep(timeoutMs, finished.signal)]);
    this.#shutdown.abort();
    await drained;
    if (this.#started) await this.#runtime.scheduler.stop();
  }

  async #drain(): Promise<void> {
    await Promise.all(this.#loops);
    await Promise.all(this.#running);
  }

  async #consume(queue: string): Promise<void> {
    const { backend, idleWait } = this.#runtime;
    const { signal } = this.#closing;
    const idle = createIdle({ backend, queue, idleWait, signal });
    const stopped = new Promise<void>((resolve) => {
      signal.addEventListener('abort', () => resolve(), { once: true });
    });
    const running = new Set<Promise<void>>();
    while (!signal.aborted) {
      const free = this.#options.concurrency - running.size;
      if (free <= 0) {
        await Promise.race([...running, stopped]);
        continue;
      }
      try {
        const lookedAt = Date.now();
        const leases = await this.#claim(queue, free);
        for (const lease of leases) this.#track(running, lease);
        if (leases.length > 0) idle.reset();
        else await idle.wait({ max: free, lookedAt });
      } catch (error) {
        this.#report(error);
        await idle.backOff();
      }
    }
    await idle.close().catch((error) => this.#report(error));
  }

  #track(running: Set<Promise<void>>, lease: Lease): void {
    const run = this.#process(lease)
      .catch((error) => this.#report(error))
      .finally(() => {
        running.delete(run);
        this.#running.delete(run);
      });
    running.add(run);
    this.#running.add(run);
  }

  #claim(queue: string, max: number): Promise<Lease[]> {
    const limit = this.#runtime.rateLimits.get(queue);
    if (limit) return this.#claimWithinRateLimit(queue, limit);
    return this.#runtime.backend.claim({ queue, max, leaseMs: this.#leaseMs });
  }

  async #claimWithinRateLimit(queue: string, limit: RateLimit): Promise<Lease[]> {
    const { backend } = this.#runtime;
    const { signal } = this.#closing;
    while (!signal.aborted) {
      const [lease] = await backend.claim({ queue, max: 1, leaseMs: this.#leaseMs });
      if (!lease) return [];
      const waitMs = await this.#takeRateLimit(lease, limit);
      if (waitMs === 0) return [lease];
      await sleep(waitMs, signal);
    }
    return [];
  }

  async #takeRateLimit(lease: Lease, limit: RateLimit): Promise<number> {
    const { backend } = this.#runtime;
    let waitMs = -1;
    try {
      waitMs = await backend.rateLimit({
        key: lease.job.queue,
        max: limit.max,
        windowMs: limit.durationMs,
      });
    } finally {
      if (waitMs !== 0) await backend.release({ lease });
    }
    return waitMs;
  }

  async #process(lease: Lease): Promise<void> {
    if (this.#closing.signal.aborted) return this.#release(lease);
    if (lease.stalled) this.emit('stalled', await this.#withPayload(lease.job));
    const task = this.#findTask(lease.job);
    if (!task) return this.#fail(lease, new Error(`no task named ${lease.job.name}`));
    if (this.#hasStalledOut(lease.job)) return this.#fail(lease, new Error(this.#stalledMessage()));
    await this.#run(lease, task);
  }

  async #run(lease: Lease, task: RegisteredTask): Promise<void> {
    const { backend, payloads, middleware, log } = this.#runtime;
    let { job } = lease;
    const outcome = await runJob({
      lease,
      task,
      backend,
      payloads,
      middleware,
      log,
      attempt: this.#attemptOf(lease.job),
      leaseMs: this.#leaseMs,
      backoffDelay: this.#options.backoffDelay ?? backoffDelay,
      shutdown: this.#shutdown.signal,
      onActive: (loaded) => {
        job = loaded;
        this.emit('active', job);
      },
      onError: (error) => this.#report(error),
    });
    await this.#settle({ lease, job, outcome });
  }

  #settle(args: { lease: Lease; job: JobRecord; outcome: Outcome }): Promise<void> {
    const { lease, job, outcome } = args;
    switch (outcome.kind) {
      case 'completed':
        return this.#complete(lease, outcome, job);
      case 'retry':
        return this.#retry(lease, outcome, job);
      case 'failed':
        return this.#fail(lease, outcome.error, job);
      case 'released':
        return this.#release(lease);
      case 'lost':
        return Promise.resolve();
    }
  }

  async #complete(
    lease: Lease,
    { stored, result }: { stored: unknown; result: unknown },
    job: JobRecord,
  ): Promise<void> {
    if (await this.#runtime.backend.complete({ lease, result: stored })) this.emit('completed', job, result);
  }

  async #retry(
    lease: Lease,
    { error, runAt }: { error: Error; runAt: number },
    job: JobRecord,
  ): Promise<void> {
    const held = await this.#runtime.backend.retry({ lease, error: error.message, runAt });
    if (held) this.emit('retrying', job, error);
  }

  async #release(lease: Lease): Promise<void> {
    await this.#runtime.backend.release({ lease });
  }

  async #fail(lease: Lease, error: Error, job?: JobRecord): Promise<void> {
    if (!(await this.#runtime.backend.fail({ lease, error: error.message }))) return;
    this.emit('failed', job ?? (await this.#withPayload(lease.job)), error);
  }

  #withPayload(job: JobRecord): Promise<JobRecord> {
    return this.#runtime.payloads.loadRecord(job).catch(() => job);
  }

  #findTask(job: JobRecord): RegisteredTask | undefined {
    const { handler } = this.#options;
    return handler ? { handler } : this.#runtime.tasks.find(job);
  }

  #attemptOf(job: JobRecord): number {
    const stallsAreFree = this.#options.maxStalledCount !== undefined;
    return stallsAreFree ? job.attemptsMade - job.stalledCount : job.attemptsMade;
  }

  #stalledMessage(): string {
    return this.#options.maxStalledCount === undefined ? 'stalled' : 'job stalled more than allowable limit';
  }

  #hasStalledOut(job: JobRecord): boolean {
    const { maxStalledCount } = this.#options;
    if (maxStalledCount !== undefined) return job.stalledCount > maxStalledCount;
    return job.attemptsMade > Math.max(job.opts.attempts ?? 1, 1);
  }

  #report(error: unknown): void {
    if (this.listenerCount('error') === 0) this.#runtime.log.error('kiq worker error', error);
    else this.emit('error', toError(error));
  }
}

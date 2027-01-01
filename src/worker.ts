import { EventEmitter } from 'node:events';
import { type BackoffDelay, backoffDelay } from './backoff.js';
import { Consumer } from './consumer.js';
import type { KiqRuntime } from './kiq.js';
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
  /** Decides how long to wait before each retry, in place of the `fixed` and `exponential` rules. */
  backoffDelay?: BackoffDelay;
}

export interface WorkerEvents {
  active: [job: JobRecord];
  completed: [job: JobRecord, result: unknown];
  /** An attempt failed and another one will follow. */
  retrying: [job: JobRecord, error: Error];
  failed: [job: JobRecord, error: Error];
  stalled: [job: JobRecord];
  progress: [job: JobRecord, progress: unknown];
  error: [error: Error];
}

const DEFAULT_LEASE_MS = 30_000;

/** Claims jobs and runs them. Create one with `kiq.worker()`. */
export class Worker extends EventEmitter<WorkerEvents> {
  readonly #runtime: KiqRuntime;
  readonly #options: WorkerOptions;
  readonly #leaseMs: number;
  readonly #shutdown: AbortController = new AbortController();
  readonly #consumers: Map<string, Consumer> = new Map();
  #watching: { stop(): Promise<void> } | undefined;
  #paused = false;
  #closed: Promise<void> | undefined;

  constructor(runtime: KiqRuntime, options: WorkerOptions) {
    super();
    if (!(options.concurrency >= 1)) throw new RangeError('concurrency must be at least 1');
    this.#runtime = runtime;
    this.#options = options;
    this.#leaseMs = options.leaseMs ?? DEFAULT_LEASE_MS;
  }

  async start(): Promise<void> {
    if (this.#watching || this.#closed) return;
    const { scheduler, tasks, pauses } = this.#runtime;
    scheduler.start();
    for (const queue of this.#options.queues ?? tasks.queues()) {
      this.#consumers.set(queue, this.#createConsumer(queue));
    }
    this.#watching = pauses.watch(() => this.#update());
  }

  /** Stops taking jobs in this worker. Resolves when its running jobs are done. */
  async pause(): Promise<void> {
    this.#paused = true;
    await this.#stopConsumers();
  }

  resume(): void {
    this.#paused = false;
    this.#update();
  }

  /** Stops claiming, waits for running jobs, then gives back the ones still running after `timeoutMs`. */
  close(timeoutMs = 30_000): Promise<void> {
    this.#closed ??= this.#close(timeoutMs);
    return this.#closed;
  }

  async #close(timeoutMs: number): Promise<void> {
    this.#paused = true;
    const finished = new AbortController();
    const drained = this.#stopConsumers().finally(() => finished.abort());
    await Promise.race([drained, sleep(timeoutMs, finished.signal)]);
    this.#shutdown.abort();
    await drained;
    await this.#runtime.events.settled();
    if (!this.#watching) return;
    await Promise.all([this.#runtime.scheduler.stop(), this.#watching.stop()]);
  }

  async #stopConsumers(): Promise<void> {
    await Promise.all([...this.#consumers.values()].map((consumer) => consumer.stop()));
  }

  #update(): void {
    for (const [queue, consumer] of this.#consumers) {
      if (this.#paused || this.#closed || this.#runtime.pauses.isPaused(queue)) void consumer.stop();
      else consumer.start();
    }
  }

  #createConsumer(queue: string): Consumer {
    return new Consumer({
      runtime: this.#runtime,
      queue,
      concurrency: this.#options.concurrency,
      leaseMs: this.#leaseMs,
      run: (lease) => this.#process(lease),
      giveBack: (lease) => this.#release(lease),
      onError: (error) => this.#report(error),
    });
  }

  async #process(lease: Lease): Promise<void> {
    if (lease.stalled) {
      this.#runtime.events.publish('stalled', lease.job);
      this.emit('stalled', await this.#withPayload(lease.job));
    }
    const task = this.#findTask(lease.job);
    if (!task) return this.#fail(lease, new Error(`no task named ${lease.job.name}`));
    if (this.#hasStalledOut(lease.job)) return this.#fail(lease, new Error(this.#stalledMessage()));
    await this.#run(lease, task);
  }

  async #run(lease: Lease, task: RegisteredTask): Promise<void> {
    const { backend, payloads, flows, middleware, log, events } = this.#runtime;
    let { job } = lease;
    const outcome = await runJob({
      lease,
      task,
      backend,
      payloads,
      flows,
      middleware,
      log,
      attempt: this.#attemptOf(lease.job),
      leaseMs: this.#leaseMs,
      backoffDelay: this.#options.backoffDelay ?? backoffDelay,
      shutdown: this.#shutdown.signal,
      onActive: (loaded) => {
        job = loaded;
        events.publish('active', job);
        this.emit('active', job);
      },
      onProgress: (progress) => {
        events.publish('progress', job);
        this.emit('progress', job, progress);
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
    if (!(await this.#runtime.backend.complete({ lease, result: stored }))) return;
    this.#runtime.events.publish('completed', job);
    this.emit('completed', job, result);
  }

  async #retry(
    lease: Lease,
    { error, runAt }: { error: Error; runAt: number },
    job: JobRecord,
  ): Promise<void> {
    if (!(await this.#runtime.backend.retry({ lease, error: error.message, runAt }))) return;
    this.#runtime.events.publish('retrying', job, error);
    this.emit('retrying', job, error);
  }

  async #release(lease: Lease): Promise<void> {
    await this.#runtime.backend.release({ lease });
  }

  async #fail(lease: Lease, error: Error, job?: JobRecord): Promise<void> {
    await this.#runtime.flows.failed({ job: lease.job, reason: `failed: ${error.message}` });
    if (!(await this.#runtime.backend.fail({ lease, error: error.message }))) return;
    this.#runtime.events.publish('failed', lease.job, error);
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

import type { JobHandle } from '../../handle.js';
import { addAll } from '../add-all.js';
import { fromKiqBackoff } from '../custom-backoff.js';
import { runAllNow } from '../run-all.js';
import type { Untyped } from '../untyped.js';
import { Job, removeJob } from './job.js';
import { type BulkJobOptions, type JobsOptions, toKiqBackoff, toKiqOptions } from './job-options.js';
import { QueueGetters } from './queue-getters.js';
import type { QueueOptions } from './queue-options.js';
import { type JobSchedulerTemplate, type RepeatOptions, toScheduleOptions } from './scheduler-options.js';
import { assertSupportedKeys, unsupported } from './unsupported.js';

interface BulkJob<DataType, NameType> {
  name: NameType;
  data: DataType;
  opts?: BulkJobOptions;
}

/** BullMQ's `Queue` on top of kiq. */
export class Queue<
  DataType = Untyped,
  ReturnType = Untyped,
  NameType extends string = string,
> extends QueueGetters<DataType, ReturnType, NameType> {
  #startedScheduler = false;

  constructor(name: string, opts: QueueOptions) {
    super(name, opts);
    assertSupportedKeys({
      given: opts,
      supported: ['kiq', 'connection', 'defaultJobOptions', 'prefix', 'skipVersionCheck'],
    });
    toKiqOptions(opts.defaultJobOptions ?? {}, opts.kiq.capabilities);
  }

  async add(
    name: NameType,
    data: DataType,
    opts?: JobsOptions,
  ): Promise<Job<DataType, ReturnType, NameType>> {
    return this.#send({ name, data, opts: this.#withDefaults(opts) });
  }

  /** Checks the options of every job before it adds the first. */
  async addBulk(jobs: BulkJob<DataType, NameType>[]): Promise<Job<DataType, ReturnType, NameType>[]> {
    const checked = jobs.map(({ name, data, opts }) => ({ name, data, opts: this.#withDefaults(opts) }));
    for (const { opts } of checked) toKiqOptions(opts, this.opts.kiq.capabilities);
    return addAll({ kiq: this.opts.kiq, jobs: checked, add: (job) => this.#send(job) });
  }

  /** Returns 1 when the job is gone and 0 when it is running. */
  remove(jobId: string): Promise<number> {
    return removeJob(this, jobId);
  }

  /** Runs all failed jobs again. `count` has no effect. */
  async retryJobs(opts: { count?: number; state?: 'failed' | 'completed' } = {}): Promise<void> {
    assertSupportedKeys({ given: opts, supported: ['count', 'state'] });
    const { state = 'failed' } = opts;
    if (state !== 'failed') throw unsupported(`retryJobs of ${state} jobs`);
    await runAllNow({ kiq: this.opts.kiq, queue: this.name, state });
  }

  /** Runs all delayed jobs now. `count` has no effect. */
  promoteJobs(_opts?: { count?: number }): Promise<void> {
    return runAllNow({ kiq: this.opts.kiq, queue: this.name, state: 'delayed' });
  }

  /** Runs a job on a schedule while this process is up. Resolves to the next job, if it is stored already. */
  async upsertJobScheduler(
    jobSchedulerId: string,
    repeatOpts: RepeatOptions,
    template: JobSchedulerTemplate<DataType, NameType> = {},
  ): Promise<Job<DataType, ReturnType, NameType> | undefined> {
    const { kiq } = this.opts;
    const when = toScheduleOptions(this.#scheduleName(jobSchedulerId), repeatOpts);
    const { name = jobSchedulerId, data = {} } = template;
    const options = toKiqOptions(this.#withDefaults(template.opts), kiq.capabilities);
    const first: { added?: Promise<JobHandle<unknown>> } = {};
    const task = {
      options,
      kiq: (payload: unknown, slot = {}): Promise<JobHandle<unknown>> => {
        const added = kiq.add({ queue: this.name, name, data: payload, opts: { ...options, ...slot } });
        first.added ??= added;
        return added;
      },
    };
    this.#startScheduler();
    await kiq.unschedule(when.name);
    kiq.schedule(task, data, when);
    await pendingMicrotasks();
    try {
      const handle = await first.added;
      return handle && (await this.getJob(handle.id));
    } catch (error) {
      await kiq.unschedule(when.name);
      throw error;
    }
  }

  /** Returns whether this process had the scheduler. */
  removeJobScheduler(jobSchedulerId: string): Promise<boolean> {
    return this.opts.kiq.unschedule(this.#scheduleName(jobSchedulerId));
  }

  /** Stops the workers of every process within 5 seconds. Running jobs go on. */
  async pause(): Promise<void> {
    await this.opts.kiq.pause({ queue: this.name });
    this.emit('paused');
  }

  async resume(): Promise<void> {
    await this.opts.kiq.resume({ queue: this.name });
    this.emit('resumed');
  }

  async isPaused(): Promise<boolean> {
    return (await this.opts.kiq.pausedQueues()).includes(this.name);
  }

  async waitUntilReady(): Promise<void> {}

  /** Stops the schedules of this queue's process. The kiq and its backend stay open. */
  async close(): Promise<void> {
    if (!this.#startedScheduler) return;
    this.#startedScheduler = false;
    await this.opts.kiq.stopScheduler();
  }

  async #send(job: {
    name: NameType;
    data: DataType;
    opts: JobsOptions;
  }): Promise<Job<DataType, ReturnType, NameType>> {
    const { name, data, opts } = job;
    const timestamp = Date.now();
    const { id } = await this.opts.kiq.add({
      queue: this.name,
      name,
      data: data === undefined ? {} : data,
      opts: toKiqOptions(opts, this.opts.kiq.capabilities),
    });
    const backoff = opts.backoff === undefined ? {} : { backoff: fromKiqBackoff(toKiqBackoff(opts.backoff)) };
    const added = new Job<DataType, ReturnType, NameType>(this, {
      id,
      name,
      data,
      opts: { attempts: 0, ...opts, ...backoff },
    });
    added.timestamp = timestamp;
    return added;
  }

  #withDefaults(opts?: JobsOptions): JobsOptions {
    return { ...this.opts.defaultJobOptions, ...opts };
  }

  #scheduleName(jobSchedulerId: string): string {
    return `${this.name}:${jobSchedulerId}`;
  }

  #startScheduler(): void {
    if (this.#startedScheduler) return;
    this.#startedScheduler = true;
    this.opts.kiq.startScheduler();
  }
}

function pendingMicrotasks(): Promise<void> {
  return new Promise((resolve) => process.nextTick(resolve));
}

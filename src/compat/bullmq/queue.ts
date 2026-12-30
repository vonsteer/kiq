import type { JobHandle } from '../../handle.js';
import type { Kiq } from '../../kiq.js';
import { addAll } from '../add-all.js';
import type { Untyped } from '../untyped.js';
import { Job, jobFromRecord, removeJob } from './job.js';
import {
  type BulkJobOptions,
  type DefaultJobOptions,
  type JobsOptions,
  toKiqBackoff,
  toKiqOptions,
} from './job-options.js';
import { checkedTypes, countByType, type JobType, listByType } from './job-state.js';
import { assertNameAndKiq } from './queue-options.js';
import { type JobSchedulerTemplate, type RepeatOptions, toScheduleOptions } from './scheduler-options.js';
import { assertSupportedKeys, type RefusingEmitter, refusingEmitter } from './unsupported.js';
import { QUEUE_METHODS, type QueueMethod } from './unsupported-methods.js';

export interface QueueOptions {
  kiq: Kiq;
  defaultJobOptions?: DefaultJobOptions;
  /** Has no effect. */
  prefix?: string;
  /** Has no effect. */
  skipVersionCheck?: boolean;
}

interface BulkJob<DataType, NameType> {
  name: NameType;
  data: DataType;
  opts?: BulkJobOptions;
}

const QueueBase: RefusingEmitter<QueueMethod> = refusingEmitter({
  methods: QUEUE_METHODS,
  events: ['error', 'paused', 'resumed'],
});

/** BullMQ's `Queue` on top of kiq. */
export class Queue<
  DataType = Untyped,
  ReturnType = Untyped,
  NameType extends string = string,
> extends QueueBase<{ error: [error: Error]; paused: []; resumed: [] }> {
  readonly name: string;
  readonly opts: QueueOptions;
  #startedScheduler = false;

  constructor(name: string, opts: QueueOptions) {
    super();
    assertNameAndKiq(name, opts);
    assertSupportedKeys({
      given: opts,
      supported: ['kiq', 'connection', 'defaultJobOptions', 'prefix', 'skipVersionCheck'],
    });
    toKiqOptions(opts.defaultJobOptions ?? {});
    this.name = name;
    this.opts = opts;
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
    for (const { opts } of checked) toKiqOptions(opts);
    return addAll({ kiq: this.opts.kiq, jobs: checked, add: (job) => this.#send(job) });
  }

  getJob(jobId: string): Promise<Job<DataType, ReturnType, NameType> | undefined> {
    return Job.fromId<DataType, ReturnType, NameType>(this, jobId);
  }

  /** `start` and `end` are inclusive and count per type. A negative one counts from the end. */
  async getJobs(
    types: JobType[] | JobType = [],
    start = 0,
    end = -1,
    asc = false,
  ): Promise<Job<DataType, ReturnType, NameType>[]> {
    const wanted = checkedTypes(typeof types === 'string' ? [types] : types);
    const { kiq } = this.opts;
    const perType = await Promise.all(wanted.map((type) => listByType({ kiq, queue: this.name, type })));
    const pages = perType.map((records) =>
      (asc ? records : records.reverse()).slice(start, end === -1 ? undefined : end + 1),
    );
    const unique = new Map(pages.flat().map((record) => [record.id, record]));
    return [...unique.values()].map((record) => jobFromRecord<DataType, ReturnType, NameType>(this, record));
  }

  getWaiting(start = 0, end = -1): Promise<Job<DataType, ReturnType, NameType>[]> {
    return this.getJobs('waiting', start, end, true);
  }

  getDelayed(start = 0, end = -1): Promise<Job<DataType, ReturnType, NameType>[]> {
    return this.getJobs('delayed', start, end, true);
  }

  getActive(start = 0, end = -1): Promise<Job<DataType, ReturnType, NameType>[]> {
    return this.getJobs('active', start, end, true);
  }

  getCompleted(start = 0, end = -1): Promise<Job<DataType, ReturnType, NameType>[]> {
    return this.getJobs('completed', start, end, false);
  }

  getFailed(start = 0, end = -1): Promise<Job<DataType, ReturnType, NameType>[]> {
    return this.getJobs('failed', start, end, false);
  }

  async getJobCounts(...types: JobType[]): Promise<Record<string, number>> {
    return countByType({ kiq: this.opts.kiq, queue: this.name, types: checkedTypes(types) });
  }

  async getJobCountByTypes(...types: JobType[]): Promise<number> {
    const counts = await this.getJobCounts(...types);
    return Object.values(counts).reduce((sum, count) => sum + count, 0);
  }

  /** Counts the jobs that wait to run, now or later. */
  async count(): Promise<number> {
    const { waiting, delayed } = await this.opts.kiq.counts({ queue: this.name });
    return waiting + delayed;
  }

  /** Returns 1 when the job is gone and 0 when it is running. */
  remove(jobId: string): Promise<number> {
    return removeJob(this, jobId);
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
    const options = toKiqOptions(this.#withDefaults(template.opts));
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
      opts: toKiqOptions(opts),
    });
    const backoff = opts.backoff === undefined ? {} : { backoff: toKiqBackoff(opts.backoff) };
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

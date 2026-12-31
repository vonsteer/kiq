import { Job, jobFromRecord } from './job.js';
import { checkedTypes, countByType, type JobState, type JobType, listByType } from './job-state.js';
import { assertNameAndKiq, type QueueOptions } from './queue-options.js';
import { type RefusingEmitter, refusingEmitter } from './unsupported.js';
import { QUEUE_METHODS, type QueueMethod } from './unsupported-methods.js';

const QueueBase: RefusingEmitter<QueueMethod> = refusingEmitter({
  methods: QUEUE_METHODS,
  events: ['error', 'paused', 'resumed'],
});

/** The part of a BullMQ queue that reads jobs. */
export abstract class QueueGetters<DataType, ReturnType, NameType extends string> extends QueueBase<{
  error: [error: Error];
  paused: [];
  resumed: [];
}> {
  readonly name: string;
  readonly opts: QueueOptions;

  constructor(name: string, opts: QueueOptions) {
    super();
    assertNameAndKiq(name, opts);
    this.name = name;
    this.opts = opts;
  }

  getJob(jobId: string): Promise<Job<DataType, ReturnType, NameType> | undefined> {
    return Job.fromId<DataType, ReturnType, NameType>(this, jobId);
  }

  async getJobState(jobId: string): Promise<JobState | 'unknown'> {
    return (await this.getJob(jobId))?.getState() ?? 'unknown';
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

  getPrioritized(start = 0, end = -1): Promise<Job<DataType, ReturnType, NameType>[]> {
    return this.getJobs('prioritized', start, end, true);
  }

  getDelayed(start = 0, end = -1): Promise<Job<DataType, ReturnType, NameType>[]> {
    return this.getJobs('delayed', start, end, true);
  }

  getWaitingChildren(start = 0, end = -1): Promise<Job<DataType, ReturnType, NameType>[]> {
    return this.getJobs('waiting-children', start, end, true);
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

  getWaitingCount(): Promise<number> {
    return this.getJobCountByTypes('waiting');
  }

  getActiveCount(): Promise<number> {
    return this.getJobCountByTypes('active');
  }

  getDelayedCount(): Promise<number> {
    return this.getJobCountByTypes('delayed');
  }

  getPrioritizedCount(): Promise<number> {
    return this.getJobCountByTypes('prioritized');
  }

  getCompletedCount(): Promise<number> {
    return this.getJobCountByTypes('completed');
  }

  getFailedCount(): Promise<number> {
    return this.getJobCountByTypes('failed');
  }
}

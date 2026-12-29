import { EventEmitter } from 'node:events';
import type { Kiq } from '../../kiq.js';
import type { JobRecord } from '../../types.js';
import type { Job } from './job.js';
import { countJobs, type JobTypes, listJobs } from './job-lists.js';
import type { JobCounts, JobId, QueueEvents } from './types.js';

/** The part of a Bull queue that reads jobs. */
export abstract class QueueGetters<T> extends EventEmitter<QueueEvents<T>> {
  readonly name: string;
  protected readonly kiq: Kiq;

  constructor(name: string, kiq: Kiq) {
    super();
    this.name = name;
    this.kiq = kiq;
  }

  protected abstract toJob(record: JobRecord): Job<T>;

  async getJob(jobId: JobId): Promise<Job<T> | null> {
    const record = await this.kiq.get({ queue: this.name, id: String(jobId) });
    return record && this.toJob(record);
  }

  async getJobs(types: JobTypes, start?: number, end?: number, asc = false): Promise<Job<T>[]> {
    const records = await listJobs({ kiq: this.kiq, queue: this.name, types, start, end, asc });
    return records.map((record) => this.toJob(record));
  }

  getWaiting(start?: number, end?: number): Promise<Job<T>[]> {
    return this.getJobs('waiting', start, end, true);
  }

  getActive(start?: number, end?: number): Promise<Job<T>[]> {
    return this.getJobs('active', start, end, true);
  }

  getDelayed(start?: number, end?: number): Promise<Job<T>[]> {
    return this.getJobs('delayed', start, end, true);
  }

  getCompleted(start?: number, end?: number): Promise<Job<T>[]> {
    return this.getJobs('completed', start, end);
  }

  getFailed(start?: number, end?: number): Promise<Job<T>[]> {
    return this.getJobs('failed', start, end);
  }

  async getJobCounts(): Promise<JobCounts> {
    return { ...(await this.kiq.counts({ queue: this.name })), paused: 0 };
  }

  getJobCountByTypes(...types: JobTypes[]): Promise<number> {
    return countJobs({ kiq: this.kiq, queue: this.name, types: types.flat() });
  }

  count(): Promise<number> {
    return this.getJobCountByTypes('waiting', 'delayed');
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

  getCompletedCount(): Promise<number> {
    return this.getJobCountByTypes('completed');
  }

  getFailedCount(): Promise<number> {
    return this.getJobCountByTypes('failed');
  }

  getPausedCount(): Promise<number> {
    return this.getJobCountByTypes('paused');
  }
}

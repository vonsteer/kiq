import { CronExpressionParser } from 'cron-parser';
import type { ScheduleOptions } from '../../scheduler.js';
import type { JobsOptions } from './job-options.js';
import { assertSupportedKeys } from './unsupported.js';

/** Give either a cron `pattern` or `every`, in milliseconds. */
export interface RepeatOptions {
  pattern?: string;
  every?: number;
  tz?: string;
}

export type JobSchedulerTemplateOptions = Omit<JobsOptions, 'jobId' | 'delay'>;

export interface JobSchedulerTemplate<DataType, NameType> {
  name?: NameType;
  data?: DataType;
  opts?: JobSchedulerTemplateOptions;
}

/** Throws if the options are wrong, so that the caller can keep the schedule it has. */
export function toScheduleOptions(name: string, repeat: RepeatOptions): ScheduleOptions {
  assertSupportedKeys({ given: repeat, supported: ['pattern', 'every', 'tz'] });
  const { pattern, every, tz } = repeat;
  if (pattern && every) {
    throw new Error('Both .pattern and .every options are defined for this repeatable job');
  }
  if (pattern) {
    const zone = tz ? { tz } : {};
    CronExpressionParser.parse(pattern, zone);
    return { name, cron: pattern, ...zone };
  }
  if (every && every > 0) return { name, every };
  throw new Error('Either .pattern or .every options must be defined for this repeatable job');
}

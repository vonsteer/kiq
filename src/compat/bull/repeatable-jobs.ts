import type { ScheduleOptions } from '../../scheduler.js';
import { slotFinder } from '../../slots.js';

/** A repeat that this process added, as Bull lists it. */
export interface RepeatableJob {
  key: string;
  name: string;
  id: string | null;
  endDate: null;
  tz: string | null;
  cron: string | null;
  every: number | null;
  next: number;
}

export interface Repeatable {
  name: string;
  jobId: string | undefined;
  schedule: ScheduleOptions;
}

/** Sorted by the next run, the last one first unless `asc`. `end` is inclusive. */
export function listRepeatables(args: {
  repeatables: Iterable<Repeatable>;
  start: number;
  end: number;
  asc: boolean;
}): RepeatableJob[] {
  const { repeatables, start, end, asc } = args;
  const now = Date.now();
  const jobs = Array.from(repeatables, (repeatable) => toRepeatableJob(repeatable, now));
  jobs.sort((a, b) => (asc ? a.next - b.next : b.next - a.next));
  return jobs.slice(start, end === -1 ? undefined : end + 1);
}

function toRepeatableJob({ name, jobId, schedule }: Repeatable, now: number): RepeatableJob {
  return {
    ...{ key: schedule.name, name, id: jobId ?? null, endDate: null },
    tz: 'cron' in schedule ? (schedule.tz ?? null) : null,
    cron: 'cron' in schedule ? schedule.cron : null,
    every: 'every' in schedule ? schedule.every : null,
    next: slotFinder(schedule)(now),
  };
}

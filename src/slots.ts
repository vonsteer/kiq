import { CronExpressionParser } from 'cron-parser';

export type ScheduleOptions = { name: string } & ({ cron: string; tz?: string } | { every: number });

/** Finds the first slot of a schedule after a moment. Throws if the schedule can't run. */
export function slotFinder(options: ScheduleOptions): (after: number) => number {
  if ('every' in options) {
    const { every } = options;
    if (!(every > 0)) throw new RangeError(`every must be over 0 ms, got ${every}`);
    return (after) => (Math.floor(after / every) + 1) * every;
  }
  const { cron, tz } = options;
  return (after) =>
    CronExpressionParser.parse(cron, { currentDate: new Date(after), ...(tz ? { tz } : {}) })
      .next()
      .getTime();
}

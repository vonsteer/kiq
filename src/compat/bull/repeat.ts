import { createHash } from 'node:crypto';
import { KiqUnsupportedError } from '../../errors.js';
import { createScheduler, type ScheduleOptions } from '../../scheduler.js';
import type { JobOptions as KiqJobOptions } from '../../types.js';
import { toNumber } from './options.js';
import type { JobId } from './types.js';
import { assertKnownKeys } from './unsupported.js';

interface Repeat {
  cron?: string | undefined;
  tz?: string | undefined;
  every?: number | undefined;
}

/** The name depends only on the arguments, so every process that adds the same repeat shares its slots. */
export function toSchedule(args: {
  queue: string;
  name: string;
  jobId: JobId | undefined;
  repeat: Repeat;
}): ScheduleOptions {
  const { queue, name, jobId, repeat } = args;
  const timing = toTiming(repeat);
  const key = JSON.stringify([queue, name, String(jobId ?? ''), timing]);
  return { name: `bull:${createHash('sha256').update(key).digest('hex')}`, ...timing };
}

/** The options the scheduler gives to the next slot, even if that slot is too far away to add now. */
export function nextSlotOptions(args: {
  options: KiqJobOptions;
  schedule: ScheduleOptions;
}): Promise<KiqJobOptions> {
  const { options, schedule } = args;
  return new Promise((resolve, reject) => {
    const scheduler = createScheduler({ maxDelayMs: Number.POSITIVE_INFINITY, onError: reject });
    const kiq = async (_: undefined, slot: KiqJobOptions = {}) => {
      resolve(slot);
      void scheduler.stop();
      return { cancel: async () => false };
    };
    scheduler.set({ options, kiq }, undefined, schedule);
    scheduler.start();
  });
}

export function isTooFarAway(error: unknown): boolean {
  return error instanceof KiqUnsupportedError && error.option.startsWith('delay over');
}

function toTiming({ cron, tz, every, ...rest }: Repeat): { cron: string; tz?: string } | { every: number } {
  assertKnownKeys({ options: rest, known: [], prefix: 'repeat.' });
  if (cron && every) {
    throw new Error('Both .cron and .every options are defined for this repeatable job');
  }
  if (cron) return { cron, ...(tz ? { tz } : {}) };
  if (every) return { every: toNumber('repeat.every', every) };
  throw new TypeError('repeat needs cron or every');
}

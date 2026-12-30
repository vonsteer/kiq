import { CronExpressionParser } from 'cron-parser';
import { KiqUnsupportedError } from './errors.js';
import { DEFAULT_KEEP_COMPLETED_MS, DEFAULT_KEEP_FAILED_MS } from './retention.js';
import { startTimer } from './timers.js';
import type { JobOptions } from './types.js';

export type ScheduleOptions = { name: string } & ({ cron: string; tz?: string } | { every: number });

/** What the scheduler needs from a task. */
export interface Schedulable<D> {
  readonly options: JobOptions;
  kiq(data: D, opts?: JobOptions): Promise<{ cancel(): Promise<boolean> }>;
}

export interface Scheduler {
  set<D>(task: Schedulable<D>, data: D, options: ScheduleOptions): void;
  remove(name: string): Promise<boolean>;
  start(): void;
  stop(): Promise<void>;
}

interface Entry {
  nextSlot(after: number): number;
  addSlot(slot: number): Promise<{ cancel(): Promise<boolean> }>;
  ready: Promise<unknown>;
  lastSlot: number;
  removed: boolean;
  cancelPending?: () => Promise<boolean>;
  timer?: NodeJS.Timeout;
  tick?: Promise<void>;
}

const MAX_WAIT_MS = 3_600_000;
const RETRY_MS = 1_000;
const MIN_KEEP_MS = 60_000;

/**
 * Adds the next slot of every schedule ahead of time, as a delayed job whose id is the slot.
 * Any number of processes can do this at once, and a slot that comes due while all are down still runs.
 */
export function createScheduler(args: { maxDelayMs: number; onError: (error: unknown) => void }): Scheduler {
  const entries = new Map<string, Entry>();
  const lookaheadMs = args.maxDelayMs / 2;
  let users = 0;

  function run(entry: Entry): void {
    if (users === 0 || entry.removed) return;
    entry.tick = addNextSlot(entry)
      .catch((error) => {
        args.onError(error);
        return RETRY_MS;
      })
      .then((waitMs) => {
        if (users > 0 && !entry.removed) entry.timer = startTimer(() => run(entry), waitMs);
      });
  }

  async function addNextSlot(entry: Entry): Promise<number> {
    await entry.ready;
    const now = Date.now();
    const slot = entry.nextSlot(now);
    if (slot - now > lookaheadMs) return Math.min(slot - now - lookaheadMs, MAX_WAIT_MS);
    if (slot > entry.lastSlot) {
      const handle = await entry.addSlot(slot);
      entry.cancelPending = () => handle.cancel().catch(ignoreUnsupported);
      entry.lastSlot = slot;
    }
    return Math.min(Math.max(slot - Date.now(), 0), MAX_WAIT_MS);
  }

  async function remove(name: string): Promise<boolean> {
    const entry = entries.get(name);
    if (!entry) return false;
    entries.delete(name);
    entry.removed = true;
    clearTimeout(entry.timer);
    await entry.tick;
    await entry.cancelPending?.();
    return true;
  }

  return {
    set(task, data, options) {
      const nextSlot = slotFinder(options);
      nextSlot(Date.now());
      const entry: Entry = {
        nextSlot,
        addSlot: (slot) => task.kiq(data, slotOptions({ task, slot, name: options.name })),
        ready: remove(options.name).catch(args.onError),
        lastSlot: 0,
        removed: false,
      };
      entries.set(options.name, entry);
      run(entry);
    },

    remove,

    start() {
      users += 1;
      if (users === 1) entries.forEach(run);
    },

    async stop() {
      users -= 1;
      if (users > 0) return;
      for (const entry of entries.values()) clearTimeout(entry.timer);
      await Promise.all([...entries.values()].map((entry) => entry.tick));
    },
  };
}

/** A backend that can't cancel still runs the slot that is already queued. */
function ignoreUnsupported(error: unknown): boolean {
  if (error instanceof KiqUnsupportedError) return false;
  throw error;
}

function slotFinder(options: ScheduleOptions): (after: number) => number {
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

function slotOptions(args: { task: Schedulable<never>; slot: number; name: string }): JobOptions {
  const { keepCompletedMs, keepFailedMs } = args.task.options;
  return {
    jobId: `cron:${args.name}:${new Date(args.slot).toISOString()}`,
    delay: args.slot - Date.now(),
    keepCompletedMs: Math.max(keepCompletedMs ?? DEFAULT_KEEP_COMPLETED_MS, MIN_KEEP_MS),
    keepFailedMs: Math.max(keepFailedMs ?? DEFAULT_KEEP_FAILED_MS, MIN_KEEP_MS),
  };
}

import { setTimeout as sleep } from 'node:timers/promises';
import { isDeepStrictEqual } from 'node:util';
import { expect } from 'vitest';

export interface JobTrace {
  state: string;
  attemptsMade?: number;
  returnvalue?: unknown;
  failedReason?: string | undefined;
}

/** What a user can see of a run. Jobs go by their label, because the library generates their ids. */
export interface Trace {
  jobs: Record<string, JobTrace>;
  starts: string[];
  events: string[];
  counts: object;
  observed: Record<string, unknown>;
  times: Record<string, number>;
}

/** What scenarios for either library have in common. */
export interface ScenarioInfo {
  name: string;
  /** Jobs overlap, so only the order of the events of each job is compared. */
  parallel?: boolean;
}

export interface JobIdentity {
  id: string;
  name: string;
}

export interface Recorder {
  event(event: string, job: JobIdentity, detail?: unknown): void;
  error(error: Error): void;
  observe(name: string, value: unknown): void;
  time(name: string, ms: number): void;
  seen(): JobIdentity[];
  finish(args: { jobs: [JobIdentity, JobTrace][]; counts: object }): Trace;
}

export interface Difference {
  path: string;
  expected: unknown;
  actual: unknown;
}

export function recordTrace({ parallel = false }: Pick<ScenarioInfo, 'parallel'>): Recorder {
  const labels = new Map<string, { job: JobIdentity; label: string }>();
  const events: { label: string; text: string }[] = [];
  const starts: string[] = [];
  const observed: Record<string, unknown> = {};
  const times: Record<string, number> = {};

  function labelOf({ id, name }: JobIdentity): string {
    const key = JSON.stringify([id, name]);
    const known = labels.get(key);
    if (known) return known.label;
    const twins = [...labels.values()].filter(({ job }) => job.name === name).length;
    const label = twins === 0 ? name : `${name}#${twins + 1}`;
    labels.set(key, { job: { id, name }, label });
    return label;
  }

  return {
    event(event, job, detail = {}) {
      const label = labelOf(job);
      if (event === 'active') starts.push(label);
      events.push({ label, text: `${event} ${label} ${JSON.stringify(detail)}` });
    },
    error: ({ message }) => void events.push({ label: '', text: `error ${message}` }),
    observe: (name, value) => void Object.assign(observed, { [name]: value }),
    time: (name, ms) => void Object.assign(times, { [name]: ms }),
    seen: () => [...labels.values()].map(({ job }) => job),
    finish({ jobs, counts }) {
      const byJob = events.toSorted((a, b) => a.label.localeCompare(b.label));
      return {
        jobs: Object.fromEntries(jobs.map(([job, trace]) => [labelOf(job), trace])),
        starts,
        events: (parallel ? byJob : events).map(({ text }) => text),
        counts,
        observed,
        times,
      };
    },
  };
}

/** Lists every value that differs. Times may be up to `toleranceMs` apart. */
export function compareTraces(args: {
  expected: unknown;
  actual: unknown;
  toleranceMs: number;
  path?: string;
}): Difference[] {
  const { expected, actual, toleranceMs, path = '' } = args;
  if (isRecord(expected) && isRecord(actual)) {
    const keys = new Set([...Object.keys(expected), ...Object.keys(actual)]);
    return [...keys].flatMap((key) =>
      compareTraces({
        expected: expected[key],
        actual: actual[key],
        toleranceMs,
        path: path ? `${path}.${key}` : key,
      }),
    );
  }
  const isTime = path.startsWith('times.') && typeof expected === 'number' && typeof actual === 'number';
  const same = isTime ? Math.abs(expected - actual) <= toleranceMs : isDeepStrictEqual(expected, actual);
  return same ? [] : [{ path, expected, actual }];
}

/** Waits until the queue has at least these counts among its own. */
export async function waitForCounts(
  queue: { getJobCounts(): Promise<object> },
  counts: Record<string, number>,
): Promise<void> {
  await expect.poll(() => queue.getJobCounts(), { interval: 20, timeout: 20_000 }).toMatchObject(counts);
}

/** Resolves `offsetMs` after the clock passes a multiple of `everyMs`. */
export async function sleepUntilOffset(args: { everyMs: number; offsetMs: number }): Promise<void> {
  const { everyMs, offsetMs } = args;
  await sleep(everyMs - ((Date.now() - offsetMs) % everyMs));
}

/** Records the time between each start and the next. */
export function recordGaps(recorder: Pick<Recorder, 'time'>, startedAt: number[]): void {
  startedAt.slice(1).forEach((at, index) => {
    recorder.time(`gap ${index + 1}`, at - (startedAt[index] ?? at));
  });
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

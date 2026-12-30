import { randomUUID } from 'node:crypto';
import { createBell } from '../bell.js';
import { decodeJob, skipCorrupt } from '../codec.js';
import { expiryOf } from '../retention.js';
import type {
  Backend,
  JobProgress,
  JobRecord,
  JobRef,
  JobState,
  JobStatus,
  Lease,
  NewJob,
} from '../types.js';

export interface MemoryEntry {
  job: NewJob & JobProgress;
  status: JobStatus;
  sequence: number;
  token?: string;
  leaseUntil: number;
  expiresAt: number;
}

export interface MemoryBackendOptions {
  now?: () => number;
  entries?: Map<string, MemoryEntry>;
}

/** The Map key of a job in `entries`. */
export function memoryKey({ queue, id }: JobRef): string {
  return JSON.stringify([queue, id]);
}

/** Keeps jobs in this process. For tests and local development. */
export function memoryBackend(options: MemoryBackendOptions = {}): Backend {
  const now = options.now ?? Date.now;
  const entries = options.entries ?? new Map<string, MemoryEntry>();
  const windows = new Map<string, { endsAt: number; used: number }>();
  const paused = new Set<string>();
  const bell = createBell();
  let sequence = 0;

  function find(ref: JobRef): MemoryEntry | undefined {
    const entry = entries.get(memoryKey(ref));
    if (!entry || entry.expiresAt > now()) return entry;
    entries.delete(memoryKey(ref));
    return undefined;
  }

  function inQueue(queue: string): MemoryEntry[] {
    return [...entries.values()].filter((entry) => entry.job.queue === queue && entry.expiresAt > now());
  }

  function held(lease: Lease): MemoryEntry | undefined {
    const entry = find(lease.job);
    return entry?.token === lease.token ? entry : undefined;
  }

  function isClaimable(entry: MemoryEntry): boolean {
    if (entry.status.state === 'active') return entry.leaseUntil <= now();
    return isPending(entry) && entry.job.runAt <= now();
  }

  function claimEntry(entry: MemoryEntry, leaseMs: number): Lease[] {
    const stalled = entry.status.state === 'active';
    const token = randomUUID();
    entry.job.attemptsMade += 1;
    entry.job.stalledCount += stalled ? 1 : 0;
    entry.job.startedAt = now();
    entry.status = { ...entry.status, state: 'active' };
    entry.token = token;
    entry.leaseUntil = now() + leaseMs;
    try {
      return [{ job: toRecord(entry), token, stalled }];
    } catch (error) {
      finish(entry, { state: 'failed', finishedAt: now(), error: String(error) });
      return [];
    }
  }

  function settle(lease: Lease, change: (entry: MemoryEntry) => void): boolean {
    const entry = held(lease);
    if (!entry) return false;
    delete entry.token;
    change(entry);
    if (isPending(entry)) void bell.ring(entry.job);
    return true;
  }

  function finish(entry: MemoryEntry, status: Extract<JobStatus, { finishedAt: number }>): void {
    entry.status = status;
    entry.expiresAt = expiryOf({ opts: entry.job.opts, ...status });
  }

  return {
    name: 'memory',
    capabilities: {
      priority: true,
      maxDelayMs: Number.POSITIVE_INFINITY,
      maxPayloadBytes: 64 * 1024 * 1024,
    },

    async add(job) {
      if (find(job)) return { id: job.id, created: false };
      entries.set(memoryKey(job), {
        job: { ...JSON.parse(JSON.stringify(job)), attemptsMade: 0, stalledCount: 0 },
        status: { state: job.runAt > now() ? 'delayed' : 'waiting' },
        sequence: sequence++,
        leaseUntil: 0,
        expiresAt: Number.POSITIVE_INFINITY,
      });
      await bell.ring(job);
      return { id: job.id, created: true };
    },

    async claim({ queue, max, leaseMs }) {
      const due = inQueue(queue).filter(isClaimable).sort(byClaimOrder).slice(0, max);
      return due.flatMap((entry) => claimEntry(entry, leaseMs));
    },

    async extend({ lease, leaseMs }) {
      const entry = held(lease);
      if (!entry) return false;
      entry.leaseUntil = now() + leaseMs;
      return true;
    },

    async update({ lease, change }) {
      const entry = held(lease);
      if (entry) Object.assign(entry.job, JSON.parse(JSON.stringify(change)));
      return entry !== undefined;
    },

    async complete({ lease, result }) {
      return settle(lease, (entry) =>
        finish(entry, {
          ...entry.status,
          state: 'completed',
          finishedAt: now(),
          result: JSON.parse(JSON.stringify(result)),
        }),
      );
    },

    async retry({ lease, error, runAt }) {
      return settle(lease, (entry) => {
        entry.status = { state: 'delayed', lastError: error };
        entry.job.runAt = runAt;
      });
    },

    async fail({ lease, error }) {
      return settle(lease, (entry) => finish(entry, { state: 'failed', finishedAt: now(), error }));
    },

    async release({ lease }) {
      return settle(lease, (entry) => {
        entry.status = { ...entry.status, state: 'waiting' };
        entry.job.attemptsMade -= 1;
      });
    },

    async remove(ref) {
      const entry = find(ref);
      if (!entry || !isPending(entry)) return false;
      return entries.delete(memoryKey(ref));
    },

    async runNow(ref) {
      const entry = find(ref);
      if (!entry || entry.status.state === 'active' || entry.status.state === 'completed') return false;
      if (entry.status.state === 'failed') {
        Object.assign(entry.job, { attemptsMade: 0, stalledCount: 0 });
        entry.status = { state: 'waiting' };
      } else {
        entry.status = { ...entry.status, state: 'waiting' };
      }
      entry.job.runAt = now();
      entry.expiresAt = Number.POSITIVE_INFINITY;
      await bell.ring(ref);
      return true;
    },

    async get(ref) {
      const entry = find(ref);
      return entry ? toRecord(entry) : null;
    },

    async list({ queue, state, limit }) {
      return inQueue(queue)
        .filter((entry) => entry.status.state === state)
        .sort(byAge)
        .slice(0, limit)
        .flatMap((entry) => skipCorrupt(() => toRecord(entry)));
    },

    async counts({ queue }) {
      const counts: Record<JobState, number> = { waiting: 0, delayed: 0, active: 0, completed: 0, failed: 0 };
      for (const entry of inQueue(queue)) counts[entry.status.state] += 1;
      return counts;
    },

    async rateLimit({ key, max, windowMs }) {
      const open = windows.get(key);
      const current = open && open.endsAt > now() ? open : { endsAt: now() + windowMs, used: 0 };
      windows.set(key, current);
      if (current.used >= max) return current.endsAt - now();
      current.used += 1;
      return 0;
    },

    async setPaused({ queue, paused: isPaused }) {
      if (isPaused) paused.add(queue);
      else paused.delete(queue);
    },

    pausedQueues: async () => [...paused],

    async nextRunAt({ queue }) {
      return inQueue(queue)
        .filter(isPending)
        .reduce((first, { job }) => Math.min(first, job.runAt), Number.POSITIVE_INFINITY);
    },

    watch: bell.watch,

    async close() {},
  };
}

function isPending(entry: MemoryEntry): boolean {
  return entry.status.state === 'waiting' || entry.status.state === 'delayed';
}

function byAge(a: MemoryEntry, b: MemoryEntry): number {
  return a.job.createdAt - b.job.createdAt || a.sequence - b.sequence;
}

function byClaimOrder(a: MemoryEntry, b: MemoryEntry): number {
  const priority = (a.job.opts.priority ?? 0) - (b.job.opts.priority ?? 0);
  return priority || a.job.runAt - b.job.runAt || byAge(a, b);
}

function toRecord({ job, status }: MemoryEntry): JobRecord {
  const error = 'lastError' in status ? { error: status.lastError } : {};
  return decodeJob(structuredClone({ ...job, ...status, ...error }));
}

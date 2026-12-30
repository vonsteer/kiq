import { randomUUID } from 'node:crypto';
import { assertSupported } from './check-options.js';
import { createEvents, type Events, type QueueEvents } from './events.js';
import { createHandle, type JobHandle } from './handle.js';
import { type Middleware, sendThrough } from './middleware.js';
import { createPauses, type Pauses } from './pauses.js';
import { createPayloads, type Payloads } from './payload.js';
import { createRegistry, type TaskRegistry } from './registry.js';
import { createScheduler, type Schedulable, type ScheduleOptions, type Scheduler } from './scheduler.js';
import { type Handler, type Logger, mergeOptions, type Task, type TaskOptions } from './task.js';
import type {
  Backend,
  BackendCapabilities,
  JobOptions,
  JobRecord,
  JobRef,
  JobState,
  NewJob,
  PayloadStore,
} from './types.js';
import { Worker, type WorkerOptions } from './worker.js';

export interface RateLimit {
  max: number;
  durationMs: number;
}

export interface KiqOptions {
  backend: Backend;
  payloadStore?: PayloadStore;
  middleware?: Middleware[];
  logger?: Logger;
  /** How long workers wait between looks at an empty queue. Doubles from `minMs` up to `maxMs`. */
  idleWait?: { minMs: number; maxMs: number };
  /** Lets workers tell other processes what they do with each job, for `kiq.events()`. */
  events?: boolean;
}

export interface Kiq {
  readonly capabilities: BackendCapabilities;
  /** Registers a handler. The options are the defaults for every job of the task. */
  task<D = void, R = unknown>(name: string, options: TaskOptions, handler: Handler<D, R>): Task<D, R>;
  task<D = void, R = unknown>(name: string, handler: Handler<D, R>): Task<D, R>;
  /** Sends a job by name, for producers that don't have the task. */
  add(job: {
    queue: string;
    name: string;
    data: unknown;
    opts?: JobOptions;
    /** Travels with the job to middleware and `ctx.job.meta`. */
    meta?: Record<string, string>;
  }): Promise<JobHandle<unknown>>;
  handle(ref: JobRef): JobHandle<unknown>;
  get(ref: JobRef): Promise<JobRecord | null>;
  /** Lists jobs in one state, oldest first. */
  jobs(args: { queue: string; state: JobState; limit?: number }): Promise<JobRecord[]>;
  counts(args: { queue: string }): Promise<Record<JobState, number>>;
  /** Sets options for a queue. The rate limit is shared by every worker. */
  queue(name: string, options: { rateLimit: RateLimit }): void;
  /** Stops the workers of every process from taking jobs of a queue, within 5 seconds. Running jobs go on. */
  pause(args: { queue: string }): Promise<void>;
  resume(args: { queue: string }): Promise<void>;
  pausedQueues(): Promise<string[]>;
  /** Hears the events of a queue from every process whose workers have `events: true`. */
  events(args: { queue: string }): QueueEvents;
  /** Runs the task on a schedule, for as long as a worker is running. */
  schedule<D>(task: Schedulable<D>, data: D, options: ScheduleOptions): void;
  /** Stops a schedule in this process and removes its next job. */
  unschedule(name: string): Promise<boolean>;
  worker(options: WorkerOptions): Worker;
  /** Runs schedules in a process that has no worker. Workers already do this. */
  startScheduler(): void;
  stopScheduler(): Promise<void>;
}

/** What workers share with the `Kiq` that created them. */
export interface KiqRuntime {
  backend: Backend;
  payloads: Payloads;
  middleware: readonly Middleware[];
  log: Logger;
  idleWait: { minMs: number; maxMs: number };
  tasks: TaskRegistry;
  rateLimits: Map<string, RateLimit>;
  scheduler: Scheduler;
  pauses: Pauses;
  events: Events;
}

/** Creates a queue client on top of a backend. */
export function createKiq(options: KiqOptions): Kiq {
  const runtime = createRuntime(options);
  const { backend, payloads, tasks, scheduler, rateLimits, pauses, events } = runtime;

  async function send(args: {
    queue: string;
    name: string;
    data: unknown;
    opts: JobOptions;
    meta?: Record<string, string>;
  }): Promise<JobRef> {
    assertSupported(backend, args.opts);
    const job = newJob(args);
    const { id } = await sendThrough(runtime.middleware, job, async () => {
      const data = await payloads.offload({ ref: job, value: job.data });
      return backend.add({ ...job, data });
    });
    return { queue: job.queue, id };
  }

  function createTask<D, R>(name: string, taskOptions: TaskOptions, handler: Handler<D, R>): Task<D, R> {
    const { queue = 'default', ...defaults } = taskOptions;
    tasks.add({ queue, name }, { handler });
    return {
      name,
      queue,
      options: defaults,
      async kiq(data, opts = {}) {
        const ref = await send({ queue, name, data, opts: mergeOptions(defaults, opts) });
        return createHandle<R>({ backend, payloads, ref });
      },
    };
  }

  function task<D = void, R = unknown>(
    name: string,
    options: TaskOptions,
    handler: Handler<D, R>,
  ): Task<D, R>;
  function task<D = void, R = unknown>(name: string, handler: Handler<D, R>): Task<D, R>;
  function task<D = void, R = unknown>(
    name: string,
    ...rest: [TaskOptions, Handler<D, R>] | [Handler<D, R>]
  ): Task<D, R> {
    return rest.length === 2 ? createTask(name, rest[0], rest[1]) : createTask(name, {}, rest[0]);
  }

  return {
    capabilities: backend.capabilities,
    task,
    async add({ opts = {}, ...job }) {
      const ref = await send({ ...job, opts: mergeOptions(opts) });
      return createHandle({ backend, payloads, ref });
    },
    handle: (ref) => createHandle({ backend, payloads, ref }),
    async get(ref) {
      const job = await backend.get(ref);
      return job && payloads.loadRecord(job);
    },
    async jobs({ queue, state, limit = 50 }) {
      const jobs = await backend.list({ queue, state, limit });
      return Promise.all(jobs.map(payloads.loadRecord));
    },
    counts: (args) => backend.counts(args),
    queue: (name, { rateLimit }) => void rateLimits.set(name, rateLimit),
    pause: ({ queue }) => pauses.set({ queue, paused: true }),
    resume: ({ queue }) => pauses.set({ queue, paused: false }),
    pausedQueues: () => backend.pausedQueues(),
    events: ({ queue }) => events.listen(queue),
    schedule: (scheduled, data, when) => scheduler.set(scheduled, data, when),
    unschedule: (name) => scheduler.remove(name),
    worker: (workerOptions) => new Worker(runtime, workerOptions),
    startScheduler: () => scheduler.start(),
    stopScheduler: () => scheduler.stop(),
  };
}

function createRuntime(options: KiqOptions): KiqRuntime {
  const { backend, payloadStore, logger = console } = options;
  return {
    backend,
    payloads: createPayloads({ backend, ...(payloadStore ? { store: payloadStore } : {}) }),
    middleware: options.middleware ?? [],
    log: logger,
    idleWait: options.idleWait ?? { minMs: 1_000, maxMs: 5_000 },
    tasks: createRegistry(),
    rateLimits: new Map(),
    pauses: createPauses({ backend, onError: (error) => logger.error('kiq pause error', error) }),
    events: createEvents({ backend, isOn: options.events === true, log: logger }),
    scheduler: createScheduler({
      maxDelayMs: backend.capabilities.maxDelayMs,
      onError: (error) => logger.error('kiq scheduler error', error),
    }),
  };
}

function newJob(args: {
  queue: string;
  name: string;
  data: unknown;
  opts: JobOptions;
  meta?: Record<string, string>;
}): NewJob {
  const createdAt = Date.now();
  return {
    meta: {},
    ...args,
    id: args.opts.jobId ?? randomUUID(),
    createdAt,
    runAt: createdAt + Math.max(args.opts.delay ?? 0, 0),
  };
}

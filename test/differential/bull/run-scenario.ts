import { randomUUID } from 'node:crypto';
import type { Job, JobStatus, Queue, QueueOptions } from 'bull';
import {
  type JobIdentity,
  type JobTrace,
  type Recorder,
  recordTrace,
  type ScenarioInfo,
  type Trace,
} from '../trace.js';
import type { Implementation, Process } from './implementations.js';

/** The label names the job in the trace, so scenarios can use Bull's default job name. */
export interface Data {
  label: string;
}

export type Processor = (job: Job<Data>) => Promise<unknown>;

/** What a scenario works with. Every queue and worker acts like a process of its own. */
export interface Bench extends Pick<Recorder, 'observe' | 'time'> {
  queue(opts?: QueueOptions): Queue<Data>;
  worker(processor: Processor, opts?: QueueOptions & { concurrency?: number }): Queue<Data>;
  /** Cuts a worker off from its backend for good, and ignores it from then on. */
  kill(worker: Queue<Data>): void;
}

export interface Scenario extends ScenarioInfo {
  run(bench: Bench): Promise<void>;
}

const STATES: JobStatus[] = ['waiting', 'active', 'completed', 'failed', 'delayed', 'paused'];

export async function runScenario(implementation: Implementation, scenario: Scenario): Promise<Trace> {
  const name = `diff-${randomUUID()}`;
  const Bull = await implementation.load();
  const { startProcess, close } = await implementation.open();
  const recorder = recordTrace(scenario);
  const alive = new Map<Queue<Data>, Process>();
  const killed: Queue<Data>[] = [];

  const bench: Bench = {
    ...recorder,
    queue(opts) {
      const process = startProcess();
      const queue = new Bull<Data>(name, { ...opts, ...process.options });
      alive.set(queue, process);
      recordEvents({ queue, recorder, isAlive: () => alive.has(queue) });
      return queue;
    },
    worker(processor, { concurrency = 1, ...opts } = {}) {
      const queue = bench.queue(opts);
      queue.process(concurrency, processor).catch(() => {});
      return queue;
    },
    kill(worker) {
      alive.get(worker)?.kill(worker);
      alive.delete(worker);
      killed.push(worker);
    },
  };

  try {
    await scenario.run(bench);
    await Promise.all([...alive.keys()].map((queue) => queue.close()));
    return await readTrace({ queue: bench.queue(), recorder });
  } finally {
    await Promise.all([...alive.keys(), ...killed].map((queue) => queue.close(true)));
    await close();
  }
}

function recordEvents(args: { queue: Queue<Data>; recorder: Recorder; isAlive: () => boolean }): void {
  const { queue, recorder, isAlive } = args;
  const record = (event: string, job: Job<Data>, detail: object = {}): void => {
    if (isAlive()) recorder.event(event, identify(job), { made: job.attemptsMade, ...detail });
  };
  queue.on('active', (job) => record('active', job));
  queue.on('completed', (job, result) => record('completed', job, { result }));
  queue.on('failed', (job, { message }) => record('failed', job, { message }));
  queue.on('stalled', (job) => record('stalled', job));
  queue.on('error', (error) => {
    if (isAlive()) recorder.error(error);
  });
}

async function readTrace(args: { queue: Queue<Data>; recorder: Recorder }): Promise<Trace> {
  const { queue, recorder } = args;
  const stored = (await queue.getJobs(STATES)).map(identify);
  const ids = new Set(stored.map(({ id }) => id));
  const gone = recorder.seen().filter(({ id }) => !ids.has(id));
  const jobs = [...gone, ...stored].map(
    async (job): Promise<[JobIdentity, JobTrace]> => [job, await readJob(queue, job)],
  );
  return recorder.finish({ jobs: await Promise.all(jobs), counts: await queue.getJobCounts() });
}

async function readJob(queue: Queue<Data>, { id }: JobIdentity): Promise<JobTrace> {
  const job = await queue.getJob(id);
  if (!job) return { state: 'gone' };
  const { attemptsMade, returnvalue, failedReason } = job;
  return { state: await job.getState(), attemptsMade, returnvalue, failedReason };
}

function identify({ id, data }: Job<Data>): JobIdentity {
  return { id: String(id), name: data.label };
}

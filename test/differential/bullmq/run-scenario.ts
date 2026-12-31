import { randomUUID } from 'node:crypto';
import type {
  FlowProducer,
  Job,
  Processor,
  Queue,
  QueueEvents,
  QueueOptions,
  Worker,
  WorkerOptions,
} from 'bullmq';
import {
  type JobIdentity,
  type JobTrace,
  type Recorder,
  recordTrace,
  type ScenarioInfo,
  type Trace,
} from '../trace.js';
import type { Implementation, Library, Process } from './implementations.js';

/** What a scenario works with. Every queue and worker acts like a process of its own. */
export interface Bench extends Pick<Recorder, 'observe' | 'time'> {
  queue(opts?: Omit<QueueOptions, 'connection'>): Queue;
  worker(processor: Processor, opts?: Omit<WorkerOptions, 'connection'>): Worker;
  queueEvents(): QueueEvents;
  flowProducer(): FlowProducer;
  /** Cuts a worker off from its backend for good, and ignores it from then on. */
  kill(worker: Worker): void;
  UnrecoverableError: Library['UnrecoverableError'];
}

export interface Scenario extends ScenarioInfo {
  run(bench: Bench): Promise<void>;
}

export async function runScenario(implementation: Implementation, scenario: Scenario): Promise<Trace> {
  const name = `diff-${randomUUID()}`;
  const { FlowProducer, Queue, QueueEvents, Worker, UnrecoverableError } = await implementation.load();
  const { startProcess, close } = await implementation.open(name);
  const recorder = recordTrace(scenario);
  const queues: (Queue | QueueEvents | FlowProducer)[] = [];
  const alive = new Map<Worker, Process>();
  const killed: Worker[] = [];

  const bench: Bench = {
    ...recorder,
    UnrecoverableError,
    queue(opts) {
      const queue = new Queue(name, { ...opts, ...startProcess().options });
      queues.push(queue);
      return queue;
    },
    worker(processor, opts) {
      const process = startProcess();
      const worker = new Worker(name, processor, { ...opts, ...process.options });
      alive.set(worker, process);
      recordEvents({ worker, recorder, isAlive: () => alive.has(worker) });
      return worker;
    },
    queueEvents() {
      const events = new QueueEvents(name, startProcess().options);
      queues.push(events);
      return events;
    },
    flowProducer() {
      const flows = new FlowProducer(startProcess().options);
      queues.push(flows);
      return flows;
    },
    kill(worker) {
      alive.get(worker)?.kill();
      alive.delete(worker);
      killed.push(worker);
    },
  };

  try {
    await scenario.run(bench);
    await Promise.all([...alive.keys()].map((worker) => worker.close()));
    return await readTrace({ queue: bench.queue(), recorder });
  } finally {
    await Promise.all([...alive.keys(), ...killed].map((worker) => worker.close(true)));
    await Promise.all(queues.map((queue) => queue.close()));
    await close();
  }
}

function recordEvents(args: { worker: Worker; recorder: Recorder; isAlive: () => boolean }): void {
  const { worker, recorder, isAlive } = args;
  const record: Recorder['event'] = (...event) => {
    if (isAlive()) recorder.event(...event);
  };
  worker.on('active', (job, from) => record('active', identify(job), { made: job.attemptsMade, from }));
  worker.on('completed', (job, result, from) => {
    record('completed', identify(job), { made: job.attemptsMade, result, from });
  });
  worker.on('failed', (job, { message }, from) => {
    if (job) record('failed', identify(job), { made: job.attemptsMade, message, from });
  });
  worker.on('stalled', (jobId, from) => {
    const job = recorder.seen().findLast(({ id }) => id === jobId);
    record('stalled', job ?? { id: jobId, name: 'never started' }, { from });
  });
  worker.on('error', (error) => {
    if (isAlive()) recorder.error(error);
  });
}

async function readTrace({ queue, recorder }: { queue: Queue; recorder: Recorder }): Promise<Trace> {
  const stored = (await queue.getJobs()).map(identify);
  const ids = new Set(stored.map(({ id }) => id));
  const gone = recorder.seen().filter(({ id }) => !ids.has(id));
  const jobs = [...gone, ...stored].map(
    async (job): Promise<[JobIdentity, JobTrace]> => [job, await readJob(queue, job)],
  );
  return recorder.finish({ jobs: await Promise.all(jobs), counts: await queue.getJobCounts() });
}

async function readJob(queue: Queue, { id }: JobIdentity): Promise<JobTrace> {
  const job: Job | undefined = await queue.getJob(id);
  if (!job) return { state: 'gone' };
  const { attemptsMade, returnvalue } = job;
  const failedReason = job.failedReason?.replaceAll(queue.name, 'q');
  return { state: await job.getState(), attemptsMade, returnvalue, failedReason };
}

function identify({ id, name }: { id?: string | undefined; name: string }): JobIdentity {
  if (id === undefined) throw new Error(`job ${name} has no id`);
  return { id, name };
}

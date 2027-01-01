import { randomUUID } from 'node:crypto';
import { addAll } from './add-all.js';
import { assertSupported } from './check-options.js';
import { AFTER_CHILDREN, refKey } from './children.js';
import { KiqUnsupportedError } from './errors.js';
import type { Flows } from './flows.js';
import type { JobHandle } from './handle.js';
import { toError } from './run-job.js';
import { mergeOptions, type Task } from './task.js';
import type { Backend, ChildRef, ChildStore, JobOptions, JobRef } from './types.js';

/** A job that runs once all its children completed. */
export interface FlowJob<D = unknown, R = unknown> {
  /** A task, or the queue and the name of a task that another process has. */
  task: Task<D, R> | { queue: string; name: string };
  data: D;
  /** A flow can't have `deduplication`, and a job with children can't have a `delay`. */
  opts?: JobOptions;
  children?: FlowJob[];
}

export interface FlowHandle<R> extends JobHandle<R> {
  /** The children that this call added, in the order given. */
  readonly children: FlowHandle<unknown>[];
}

export interface SendArgs {
  queue: string;
  name: string;
  data: unknown;
  opts: JobOptions;
  meta?: Record<string, string>;
  id?: string;
  parent?: JobRef;
  children?: ChildRef[];
}

export interface AddedJob {
  ref: JobRef;
  children: AddedJob[];
}

interface PlannedJob extends ChildRef {
  data: unknown;
  opts: JobOptions;
  children: PlannedJob[];
}

interface FlowDeps {
  backend: Backend;
  flows: Flows;
  send(job: SendArgs): Promise<{ ref: JobRef; created: boolean }>;
}

/** Checks a whole flow, then adds each parent before its children, so that a child always finds its parent. */
export async function addFlow({ flow, ...deps }: FlowDeps & { flow: FlowJob }): Promise<AddedJob> {
  const { backend } = deps;
  const store = backend.children;
  if (!store) throw new KiqUnsupportedError({ option: 'flows', by: `the ${backend.name} backend` });
  const planned = plan(flow);
  assertFlow(backend, planned);
  return addJob({ ...deps, store, job: planned });
}

function plan({ task, data, opts = {}, children = [] }: FlowJob): PlannedJob {
  const merged = mergeOptions('options' in task ? task.options : {}, opts);
  const { queue, name } = task;
  return { queue, name, data, id: merged.jobId ?? randomUUID(), opts: merged, children: children.map(plan) };
}

function assertFlow(backend: Backend, { id, opts, children }: PlannedJob): void {
  const refuse = (option: string): never => {
    throw new KiqUnsupportedError({ option, by: 'kiq' });
  };
  assertSupported(backend, opts);
  if (opts.deduplication) refuse('deduplication in a flow');
  if (opts.delay && children.length > 0) refuse('delay on a job with children');
  if (new Set(children.map(refKey)).size < children.length) {
    throw new Error(`job ${id} has two children with the same queue and jobId`);
  }
  for (const child of children) assertFlow(backend, child);
}

type AddArgs = FlowDeps & { store: ChildStore; job: PlannedJob; parent?: JobRef };

async function addJob(args: AddArgs): Promise<AddedJob> {
  const { backend, job, parent, send } = args;
  const children = job.children.map(({ queue, id, name }) => ({ queue, id, name }));
  const { ref, created } = await send({ ...job, children, ...(parent && { parent }) });
  const missing = created ? job.children : await rejoin({ ...args, ref });
  const added = await addAll({
    capabilities: backend.capabilities,
    jobs: missing,
    add: (child) => addChild({ ...args, job: child, parent: ref }),
  });
  return { ref, children: added };
}

async function addChild(args: AddArgs & { parent: JobRef }): Promise<AddedJob> {
  const { job, parent, flows } = args;
  try {
    return await addJob(args);
  } catch (error) {
    const reason = `could not be added: ${toError(error).message}`;
    await flows.failed({ job: { queue: job.queue, id: job.id, parent }, reason }).catch(() => {});
    throw error;
  }
}

/** Finishes what an earlier call left half done for a job that is already there. Returns the children to add. */
async function rejoin(args: AddArgs & { ref: JobRef }): Promise<PlannedJob[]> {
  const { backend, flows, store, job, parent, ref } = args;
  const existing = await backend.get(ref);
  if (!existing) return [];
  if (parent && (!existing.parent || refKey(existing.parent) !== refKey(parent))) {
    throw new Error(`job ${ref.id} of queue ${ref.queue} already exists outside this flow`);
  }
  if (existing.state === 'completed') await flows.completed({ job: existing, result: existing.result });
  if (existing.state === 'failed') await flows.failed({ job: existing, reason: `failed: ${existing.error}` });
  if (existing.runAt !== AFTER_CHILDREN) return [];
  const done = await store.results(ref);
  const waitedFor = new Set(existing.children?.map(refKey));
  return job.children.filter((child) => waitedFor.has(refKey(child)) && !done.has(refKey(child)));
}

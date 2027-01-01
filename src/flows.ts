import { AFTER_CHILDREN, refKey } from './children.js';
import { KiqCorruptJobError, KiqUnsupportedError } from './errors.js';
import type { Events } from './events.js';
import type { Payloads } from './payload.js';
import type { Backend, ChildRef, JobRecord, JobRef } from './types.js';

/** A child that completed, with what its handler returned. */
export interface ChildResult extends ChildRef {
  result: unknown;
}

type FlowMember = JobRef & { parent?: JobRef };

/** Tells parents what happened to their children. Every call can be repeated, because workers can crash. */
export interface Flows {
  /** Runs before the child completes, so that a crash in between repeats the child. */
  completed(args: { job: FlowMember; result: unknown }): Promise<void>;
  /** Fails every job above this one. `reason` says what happened to it. */
  failed(args: { job: FlowMember; reason: string }): Promise<void>;
  /** Fails every job above one that is about to be removed. */
  removing(ref: JobRef): Promise<void>;
  results(job: JobRecord | null): Promise<ChildResult[]>;
}

export function createFlows(args: { backend: Backend; payloads: Payloads; events: Events }): Flows {
  const { backend, payloads, events } = args;
  const store = backend.children;

  async function failed({ job, reason }: { job: FlowMember; reason: string }): Promise<void> {
    if (!store || !job.parent) return;
    const parent = await backend.get(job.parent);
    if (!parent) return;
    const error = new Error(`child ${job.id} of queue ${job.queue} ${reason}`);
    if (await store.failParent({ parent, child: refKey(job), error: error.message })) {
      events.publish('failed', parent, error);
    } else if (parent.state !== 'failed' || parent.runAt !== AFTER_CHILDREN) {
      await backend.runNow({ ...job.parent, afterChildren: true });
      return;
    }
    await failed({ job: parent, reason: `failed: ${error.message}` });
  }

  return {
    failed,

    async completed({ job, result }) {
      if (!store || !job.parent) return;
      await store.record({ parent: job.parent, child: refKey(job), result });
      await backend.runNow({ ...job.parent, afterChildren: true });
    },

    async removing(ref) {
      if (!store) return;
      const job = await backend.get(ref).catch(ignoreUnreadable);
      if (job?.state === 'waiting' || job?.state === 'delayed') await failed({ job, reason: 'was removed' });
    },

    async results(job) {
      if (!store || !job?.children) return [];
      const results = await store.results(job);
      const done = job.children.filter((child) => results.has(refKey(child)));
      return Promise.all(
        done.map(async (child) => ({ ...child, result: await payloads.load(results.get(refKey(child))) })),
      );
    },
  };
}

function ignoreUnreadable(error: unknown): null {
  if (error instanceof KiqCorruptJobError || error instanceof KiqUnsupportedError) return null;
  throw error;
}

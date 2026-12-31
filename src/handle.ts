import { trustTaskType } from './codec.js';
import { KiqJobFailedError, KiqTimeoutError } from './errors.js';
import type { Flows } from './flows.js';
import type { Payloads } from './payload.js';
import { sleep } from './timers.js';
import type { Backend, JobRecord, JobRef, JobState } from './types.js';

export interface JobHandle<R> {
  readonly id: string;
  readonly queue: string;
  /** Waits for the job to finish. Rejects if it failed, is gone, or `timeout` ms passed (30 s by default). */
  result(opts?: { timeout?: number; pollMs?: number }): Promise<R>;
  /** Removes the job if it is waiting or delayed. If a job of a flow waits for it, that one fails. */
  cancel(): Promise<boolean>;
  /**
   * Runs a delayed job early, or starts a failed one over with all its attempts. False if it is running, done, gone
   * or waits for children.
   */
  runNow(): Promise<boolean>;
  state(): Promise<JobState | null>;
}

export function createHandle<R>(args: {
  backend: Backend;
  payloads: Payloads;
  flows: Flows;
  ref: JobRef;
}): JobHandle<R> {
  const { backend, payloads, flows, ref } = args;
  return {
    id: ref.id,
    queue: ref.queue,

    async result({ timeout = 30_000, pollMs = 500 } = {}) {
      const deadline = Date.now() + timeout;
      while (true) {
        const job = await backend.get(ref);
        if (isCompleted(job, ref)) return trustTaskType<R>(await payloads.load(job.result));
        const left = deadline - Date.now();
        if (left <= 0) throw new KiqTimeoutError(`job ${ref.id} did not finish in ${timeout} ms`);
        await sleep(Math.min(pollMs, left));
      }
    },

    async cancel() {
      await flows.removing(ref);
      return backend.remove(ref);
    },
    runNow: () => backend.runNow(ref),
    state: async () => (await backend.get(ref))?.state ?? null,
  };
}

function isCompleted(
  job: JobRecord | null,
  { id }: JobRef,
): job is Extract<JobRecord, { state: 'completed' }> {
  if (!job) throw new KiqJobFailedError(`job ${id} does not exist or is no longer kept`);
  if (job.state === 'failed') throw new KiqJobFailedError(job.error);
  return job.state === 'completed';
}

import { jsonBytes, type Payloads } from './payload.js';
import type { Ctx } from './task.js';
import type { Backend, JobRecord, Lease } from './types.js';

/** Stores the changes a handler makes to its job, and keeps the record it got up to date. */
export function createJobChanges(args: {
  lease: Lease;
  job: JobRecord;
  backend: Backend;
  payloads: Payloads;
  onProgress(progress: unknown): void;
}): Pick<Ctx, 'updateData' | 'updateProgress'> {
  const { lease, job, backend, payloads, onProgress } = args;

  function store(value: unknown, other: unknown): Promise<unknown> {
    return payloads.offload({ ref: lease.job, value, usedBytes: jsonBytes(other) });
  }

  function assertHeld(held: boolean): void {
    if (!held) throw new Error(`job ${job.id} no longer runs in this handler`);
  }

  return {
    async updateData(value) {
      const data = await store(value, lease.job.progress);
      assertHeld(await backend.update({ lease, change: { data } }));
      lease.job.data = data;
      job.data = value;
    },

    async updateProgress(value) {
      const progress = await store(value, lease.job.data);
      assertHeld(await backend.update({ lease, change: { progress } }));
      lease.job.progress = progress;
      job.progress = value;
      onProgress(value);
    },
  };
}

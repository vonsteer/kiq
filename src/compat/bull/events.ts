import type { QueueEvents } from '../../events.js';
import type { Kiq } from '../../kiq.js';
import { toError } from '../../run-job.js';
import type { JobRecord } from '../../types.js';
import type { Worker } from '../../worker.js';
import { type Job, markCompleted, markFailed } from './job.js';
import type { Queue } from './queue.js';

/** A listener that throws must not stop the job, so its error goes to the `error` listeners. */
export function emitSafely<T>(queue: Queue<T>, emit: () => void): void {
  try {
    emit();
  } catch (error) {
    try {
      queue.emit('error', toError(error));
    } catch (errorFromListener) {
      console.error(errorFromListener);
    }
  }
}

/** Emits what the workers of every process do as Bull's `global:` events. */
export function forwardGlobalEvents<T>({ kiq, queue }: { kiq: Kiq; queue: Queue<T> }): QueueEvents {
  const events = kiq.events({ queue: queue.name });
  events.on('active', ({ id }) => emitSafely(queue, () => queue.emit('global:active', id, 'waiting')));
  events.on('completed', ({ id }) =>
    emitSafely(queue, () => queue.emit('global:completed', id, undefined, 'active')),
  );
  events.on('failed', ({ id, error }) =>
    emitSafely(queue, () => queue.emit('global:failed', id, error, 'active')),
  );
  events.on('stalled', ({ id }) => emitSafely(queue, () => queue.emit('global:stalled', id)));
  events.on('progress', ({ id }) => emitSafely(queue, () => queue.emit('global:progress', id)));
  events.on('error', (error) => emitSafely(queue, () => queue.emit('error', error)));
  return events;
}

/** Emits what happens on a kiq worker as Bull events. */
export function forwardEvents<T>(args: {
  worker: Worker;
  queue: Queue<T>;
  maxStalledCount: number;
  toJob: (record: JobRecord) => Job<T>;
}): void {
  const { worker, queue, maxStalledCount, toJob } = args;
  const onFailure = (final: boolean) => (record: JobRecord, error: Error) => {
    const job = toJob(record);
    markFailed({ job, error, final });
    emitSafely(queue, () => queue.emit('failed', job, error, 'active'));
  };
  worker.on('retrying', onFailure(false));
  worker.on('failed', onFailure(true));
  worker.on('completed', (record, result) => {
    const job = toJob(record);
    markCompleted(job, result);
    emitSafely(queue, () => queue.emit('completed', job, result, 'active'));
  });
  worker.on('progress', (record, progress) => {
    emitSafely(queue, () => queue.emit('progress', toJob(record), progress));
  });
  worker.on('stalled', (record) => {
    if (record.stalledCount > maxStalledCount) return;
    emitSafely(queue, () => queue.emit('stalled', toJob(record)));
  });
  worker.on('error', (error) => emitSafely(queue, () => queue.emit('error', error)));
}

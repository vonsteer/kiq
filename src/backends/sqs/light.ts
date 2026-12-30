import type { Mail } from './mail.js';
import { addressOf, hashOf } from './message.js';
import { type Mode, withReceives } from './mode.js';
import type { Rows } from './rows.js';

/** Trusts the FIFO queue to deliver a job once, and its receive count to tell when a worker died. */
export function lightMode({ mail, rows }: { mail: Mail; rows: Rows | undefined }): Mode {
  return {
    async add(job) {
      const { id, runAt } = job;
      await mail.send({
        ...{ ...addressOf(job), kind: 'light', runAt, dedupeKey: hashOf(job) },
        job: { ...job, attemptsMade: 0, stalledCount: 0, state: 'waiting' },
      });
      return { id, created: true };
    },

    async open({ message, messageId, receives }) {
      if (message.kind !== 'light') throw new Error(`queue ${message.queue} is not tracked here`);
      const job = withReceives({ job: message.job, receives });
      return {
        job: { ...job, state: 'active', startedAt: Date.now() },
        token: messageId,
        stalled: receives > 1,
      };
    },

    async requeue({ lease: { job }, dedupeKey, retry }) {
      const runAt = retry?.runAt ?? job.runAt;
      const next = retry
        ? { ...job, runAt, lastError: retry.error }
        : { ...job, attemptsMade: job.attemptsMade - 1 };
      await mail.send({ ...addressOf(job), kind: 'light', runAt, dedupeKey, job: next });
      return true;
    },

    /** The message can't change, so the next one takes the change along with the job. */
    update: async () => true,

    complete: async () => true,

    async fail({ lease, error }) {
      await rows?.addFailed({ job: lease.job, error });
      return true;
    },

    /** Only failed jobs have a row. The key stops two callers from sending the same failure twice. */
    async runNow({ ref, rows }) {
      const failed = await rows.get(ref);
      if (failed?.state !== 'failed') return false;
      const { error: _, finishedAt, ...job } = failed;
      const runAt = Date.now();
      const dedupeKey = hashOf({ queue: ref.queue, id: JSON.stringify([ref.id, finishedAt]) });
      await mail.send({
        ...{ ...addressOf(job), kind: 'light', runAt, dedupeKey },
        job: { ...job, runAt, state: 'waiting', attemptsMade: 0, stalledCount: 0 },
      });
      return rows.removeFailed(ref);
    },
  };
}

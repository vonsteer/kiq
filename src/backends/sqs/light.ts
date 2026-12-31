import type { Lease } from '../../types.js';
import type { Mail } from './mail.js';
import { addressOf, hashOf } from './message.js';
import { type Mode, withReceives } from './mode.js';
import type { Rows } from './rows.js';

/** Trusts the FIFO queue to deliver a job once, and its receive count to tell the attempts. */
export function lightMode({ mail, rows }: { mail: Mail; rows: Rows | undefined }): Mode {
  const changed = new WeakSet<Lease>();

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
        stalled: receives > 1 && job.attemptsMade > Math.max(job.opts.attempts ?? 1, 1),
      };
    },

    hasChanged: (lease) => changed.has(lease),

    /** SQS counts the attempt when it hands the message over again. */
    postpone: async () => true,

    async resend({ lease: { job }, delivery: { messageId, group }, retry }) {
      const runAt = retry?.runAt ?? job.runAt;
      const next = retry
        ? { ...job, runAt, lastError: retry.error }
        : { ...job, attemptsMade: job.attemptsMade - 1 };
      const message = { ...addressOf(job), kind: 'light', runAt, dedupeKey: messageId, job: next } as const;
      await mail.send(message, group);
      return true;
    },

    /** The message can't change, so the next attempt needs a new one. */
    async update({ lease }) {
      changed.add(lease);
      return true;
    },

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

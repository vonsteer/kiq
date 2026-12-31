import { randomUUID } from 'node:crypto';
import { sleep } from '../../timers.js';
import type { Lease } from '../../types.js';
import type { Delivery } from './lane.js';
import type { Mail, Receipt } from './mail.js';
import { addressOf, type Message } from './message.js';
import type { Mode } from './mode.js';
import type { RowClaim, Rows } from './rows.js';

const LOOK_AGAIN_MS = [0, 10, 40, 100, 200];
const FRESH_MS = 1_000;
const ADD_TIMEOUT_MS = 30_000;
const FORGET_MS = 60_000;
const SOON_MS = 1_000;

function waitFor({
  claimed,
  receives,
}: {
  claimed: 'missing' | { dueAt: number };
  receives: number;
}): number {
  if (claimed === 'missing') return Math.min(2 ** receives, 30) * 1_000;
  return Math.max(claimed.dueAt - Date.now(), 0);
}

/**
 * Keeps a row per job. `add` sends the message before it writes the row, so a crash in between leaves
 * a message without a row, which workers drop, and never a row that no message will run.
 */
export function trackedMode({ mail, rows }: { mail: Mail; rows: Rows }): Mode {
  async function claimRow({
    message,
    sentAt,
  }: Delivery & { message: { version: string } }): Promise<RowClaim> {
    let claimed = await rows.claim(message);
    for (const ms of LOOK_AGAIN_MS) {
      if (claimed !== 'missing' || Date.now() - sentAt > FRESH_MS) return claimed;
      await sleep(ms);
      claimed = await rows.claim(message);
    }
    return claimed;
  }

  /** A message can come back early, when its worker died before it hid it. Waits if that is only just. */
  async function claimWhenDue(delivery: Parameters<typeof claimRow>[0]): Promise<RowClaim> {
    const claimed = await claimRow(delivery);
    if (typeof claimed === 'string' || 'job' in claimed) return claimed;
    const waitMs = claimed.dueAt - Date.now();
    if (waitMs > SOON_MS) return claimed;
    await sleep(Math.max(waitMs, 0) + 1);
    return rows.claim(delivery.message);
  }

  async function drop(args: {
    message: Message & { kind: 'tracked' };
    receipt: Receipt;
    claimed: 'missing' | 'outdated';
  }): Promise<void> {
    const { message, receipt, claimed } = args;
    await mail.delete(receipt);
    if (claimed === 'missing' && message.failure)
      throw new Error(`failed job ${message.id} can't run again, because its row is gone`);
  }

  async function redrive({ failure, ...message }: Message & { kind: 'tracked' }): Promise<void> {
    const job = failure && (await rows.redrive({ ...message, failure }));
    if (job) await rows.dedupe.runsAgain(job);
  }

  async function finished({ job }: Lease): Promise<boolean> {
    await rows.dedupe.finished(job);
    return true;
  }

  return {
    async add(job) {
      const { id, runAt } = job;
      if (job.opts.jobId !== undefined && (await rows.get(job))) return { id, created: false };
      const seen = await rows.dedupe.look(job);
      if ('heldBy' in seen) return { id: seen.heldBy, created: false };
      const version = randomUUID();
      const sentAt = Date.now();
      await mail.send({ ...addressOf(job), kind: 'tracked', runAt, dedupeKey: version, version });
      if (Date.now() - sentAt > ADD_TIMEOUT_MS) throw new Error(`job ${id} took too long to send`);
      if (job.opts.deduplication) return rows.dedupe.add({ job, version, seen });
      return { id, created: await rows.add({ job, version }) };
    },

    async open(delivery) {
      const { message, receipt, receives, sentAt } = delivery;
      if (message.kind !== 'tracked') throw new Error(`queue ${message.queue} is tracked here`);
      await redrive(message);
      const claimed = await claimWhenDue({ ...delivery, message });
      if (claimed === 'outdated' || (claimed === 'missing' && Date.now() - sentAt > FORGET_MS)) {
        await drop({ message, receipt, claimed });
        return null;
      }
      if (claimed !== 'missing' && 'job' in claimed) return claimed;
      await mail.hide({ receipt, ms: waitFor({ claimed, receives }) });
      return null;
    },

    hasChanged: () => false,
    postpone: (args) => rows.requeue(args),

    /** The group keeps the new message back until the old one is gone, so its row is written by then. */
    async resend({ lease, delivery: { message, messageId, group }, retry }) {
      await mail.send({ ...message, dedupeKey: messageId, runAt: retry?.runAt ?? lease.job.runAt }, group);
      return rows.requeue({ lease, retry });
    },

    /** Writes the row first. If the message can't be sent, the caller can run the waiting job again. */
    async runNow({ ref }) {
      const due = await rows.runNow({ ...ref, version: randomUUID() });
      if (!due) return false;
      const { job, version } = due;
      await rows.dedupe.runsAgain(job);
      await mail.send({ ...addressOf(job), kind: 'tracked', runAt: job.runAt, dedupeKey: version, version });
      return true;
    },

    update: (args) => rows.update(args),
    complete: async (args) => (await rows.complete(args)) && finished(args.lease),
    fail: async (args) => (await rows.fail(args)) && finished(args.lease),
  };
}

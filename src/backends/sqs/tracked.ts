import { randomUUID } from 'node:crypto';
import { sleep } from '../../timers.js';
import type { Delivery } from './lane.js';
import type { Mail } from './mail.js';
import { addressOf } from './message.js';
import type { Mode } from './mode.js';
import type { RowClaim, Rows } from './rows.js';

const LOOK_AGAIN_MS = [0, 10, 40, 100, 200];
const FRESH_MS = 1_000;
const ADD_TIMEOUT_MS = 30_000;
const FORGET_MS = 60_000;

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

  return {
    async add(job) {
      const { id, runAt } = job;
      if (job.opts.jobId !== undefined && (await rows.get(job))) return { id, created: false };
      const version = randomUUID();
      const sentAt = Date.now();
      await mail.send({ ...addressOf(job), kind: 'tracked', runAt, dedupeKey: version, version });
      if (Date.now() - sentAt > ADD_TIMEOUT_MS) throw new Error(`job ${id} took too long to send`);
      return { id, created: await rows.add({ job, version }) };
    },

    async open(delivery) {
      const { message, receipt, receives, sentAt } = delivery;
      if (message.kind !== 'tracked') throw new Error(`queue ${message.queue} is tracked here`);
      const claimed = await claimRow({ ...delivery, message });
      if (claimed === 'outdated' || (claimed === 'missing' && Date.now() - sentAt > FORGET_MS)) {
        await mail.delete(receipt);
        return null;
      }
      if (claimed !== 'missing') return claimed;
      await mail.hide({ receipt, ms: Math.min(2 ** receives, 30) * 1_000 });
      return null;
    },

    async requeue({ lease, dedupeKey, retry }) {
      const version = randomUUID();
      const next = { ...addressOf(lease.job), kind: 'tracked', dedupeKey, version } as const;
      await mail.send({ ...next, runAt: retry?.runAt ?? lease.job.runAt });
      return rows.requeue({ lease, version, retry });
    },

    /** Writes the row first. If the message can't be sent, the caller can run the waiting job again. */
    async runNow({ ref }) {
      const version = randomUUID();
      const job = await rows.runNow({ ...ref, version });
      if (!job) return false;
      await mail.send({ ...addressOf(job), kind: 'tracked', runAt: job.runAt, dedupeKey: version, version });
      return true;
    },

    update: (args) => rows.update(args),
    complete: (args) => rows.complete(args),
    fail: (args) => rows.fail(args),
  };
}

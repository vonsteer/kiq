import { startTimer } from '../../timers.js';
import type { Backend, Lease } from '../../types.js';
import type { Delivery } from './lane.js';
import type { Mail } from './mail.js';
import type { Mode } from './mode.js';

type LeaseMethod = 'extend' | 'update' | 'complete' | 'fail' | 'retry' | 'release';

/** The leases of this process, and the messages that they hold. */
export interface Leases extends Pick<Backend, LeaseMethod> {
  open(delivery: Delivery): Promise<Lease[]>;
}

const DAY_MS = 86_400_000;
/** SQS hides a message for 12 hours at most, counted from its receive. */
const MAX_HIDDEN_MS = DAY_MS / 2 - 60_000;
/** SQS deletes a message 14 days after it was sent, also while it is hidden. */
const MAX_AGE_MS = 7 * DAY_MS;
const MAX_LATE_MS = 100;

export function createLeases(args: {
  mail: Mail;
  isTracked(queue: string): boolean;
  modeOf(queue: string): Mode;
  onError(error: unknown): void;
}): Leases {
  const { mail, isTracked, modeOf, onError } = args;
  const deliveries = new WeakMap<Lease, Delivery>();

  function heldBy(lease: Lease): Delivery | undefined {
    const delivery = deliveries.get(lease);
    return delivery && delivery.hiddenUntil > Date.now() ? delivery : undefined;
  }

  async function settle(
    lease: Lease,
    change: (args: { mode: Mode; delivery: Delivery }) => Promise<boolean>,
  ): Promise<boolean> {
    const delivery = heldBy(lease);
    if (!delivery) return false;
    deliveries.delete(lease);
    const { queue } = lease.job;
    if (!(await change({ mode: modeOf(queue), delivery }))) return false;
    try {
      await mail.delete(delivery.receipt);
      return true;
    } catch (error) {
      onError(error);
      return isTracked(queue);
    }
  }

  /** SQS only hides for whole seconds. Rounds up first, so a crash before the second call costs little. */
  async function hideUntil({ delivery, runAt }: { delivery: Delivery; runAt: number }): Promise<void> {
    const { receipt, extending } = delivery;
    await Promise.allSettled([extending]);
    const ms = Math.max(runAt - Date.now(), 0);
    await mail.hide({ receipt, ms });
    const waitMs = runAt - Date.now();
    if (waitMs <= 0 || Math.ceil(ms / 1_000) * 1_000 - ms < MAX_LATE_MS) return;
    const partMs = waitMs % 1_000;
    startTimer(() => mail.hide({ receipt, ms: waitMs - partMs }).catch(onError), partMs + 1);
  }

  return {
    async open(delivery) {
      const lease = await modeOf(delivery.message.queue).open(delivery);
      if (!lease) return [];
      deliveries.set(lease, delivery);
      return [lease];
    },

    async extend({ lease, leaseMs }) {
      const delivery = heldBy(lease);
      if (!delivery) return false;
      delivery.extending = mail.hide({ receipt: delivery.receipt, ms: leaseMs });
      await delivery.extending;
      delivery.hiddenUntil = Date.now() + leaseMs;
      return true;
    },

    update: async ({ lease, change }) =>
      heldBy(lease) !== undefined && modeOf(lease.job.queue).update({ lease, change }),

    complete: ({ lease, result }) => settle(lease, ({ mode }) => mode.complete({ lease, result })),

    fail: ({ lease, error }) =>
      settle(lease, async ({ mode }) => {
        const { job } = lease;
        await mail.bury({ job, error, kind: isTracked(job.queue) ? 'tracked' : 'light' });
        return mode.fail({ lease, error });
      }),

    /** Hides the message until `runAt`. If that fails, the message comes back when the lease ends. */
    async retry({ lease, ...retry }) {
      const delivery = heldBy(lease);
      if (!delivery) return false;
      const { runAt } = retry;
      const mode = modeOf(lease.job.queue);
      const { receivedAt, sentAt } = delivery;
      const limit = Math.min(receivedAt + MAX_HIDDEN_MS, sentAt + MAX_AGE_MS);
      if (runAt > limit || mode.hasChanged(lease))
        return settle(lease, () => mode.resend({ lease, delivery, retry }));
      deliveries.delete(lease);
      if (!(await mode.postpone({ lease, retry }))) return false;
      await hideUntil({ delivery, runAt }).catch(onError);
      return true;
    },

    release: ({ lease }) => settle(lease, ({ mode, delivery }) => mode.resend({ lease, delivery })),
  };
}

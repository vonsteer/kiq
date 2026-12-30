import type { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import type { SQSClient } from '@aws-sdk/client-sqs';
import { createBell } from '../../bell.js';
import { KiqUnsupportedError } from '../../errors.js';
import type { Backend, Lease } from '../../types.js';
import { createDelays } from './delays.js';
import { createLane, type Delivery, type Lane } from './lane.js';
import { lightMode } from './light.js';
import { createMail } from './mail.js';
import { type Mode, withReceives } from './mode.js';
import { createRows, type Rows } from './rows.js';
import { trackedMode } from './tracked.js';

export { tableDefinition, ttlAttribute } from './table.js';

export interface SqsBackendOptions {
  client: SQSClient;
  /** The FIFO queue of a kiq queue. Quiet kiq queues can share one. */
  jobsUrl: (queue: string) => string;
  /** One standard queue for the delayed jobs and retries of every kiq queue. */
  delaysUrl: string;
  /** Keeps a row per job in DynamoDB, for everything SQS can't tell. `except` lists queues to leave out. */
  tracking?: { client: DynamoDBClient; table: string; except?: readonly string[] };
}

/** The attributes of the FIFO queues that `jobsUrl` returns. */
export const jobsQueueAttributes: Record<string, string> = {
  FifoQueue: 'true',
  DeduplicationScope: 'messageGroup',
  FifoThroughputLimit: 'perMessageGroupId',
  MessageRetentionPeriod: '1209600',
};

const MAX_PAYLOAD_BYTES = 350_000;
const CLAIM_WAIT_MS = 100;

/** Sends jobs through SQS, and keeps their state in DynamoDB for the queues that are tracked. */
export function sqsBackend({ client, jobsUrl, delaysUrl, tracking }: SqsBackendOptions): Backend {
  const mail = createMail({ client, jobsUrl, delaysUrl });
  const rows = tracking && createRows(tracking);
  const light = lightMode({ mail, rows });
  const tracked = rows && trackedMode({ mail, rows });
  const bell = createBell();
  const lanes = new Map<string, Lane>();
  const deliveries = new WeakMap<Lease, Delivery>();
  let waiting = 0;
  let watchers = 0;
  let failure: { error: unknown } | undefined;

  /** The next claim throws the error, so it reaches the worker's `error` event. */
  function report(error: unknown): void {
    failure = { error };
    bell.ringAll();
  }

  const delays = createDelays({ client, url: delaysUrl, mail, isWanted: () => waiting > 0, onError: report });

  function isTracked(queue: string): boolean {
    return tracking !== undefined && !tracking.except?.includes(queue);
  }

  function modeOf(queue: string): Mode {
    return tracked && isTracked(queue) ? tracked : light;
  }

  function rowsFor({ queue, option }: { queue?: string; option: string }): Rows {
    if (rows && (queue === undefined || isTracked(queue))) return rows;
    throw new KiqUnsupportedError({ option, by: 'the sqs backend without tracking' });
  }

  function laneOf(queue: string): Lane {
    const url = jobsUrl(queue);
    const lane = lanes.get(url) ?? createLane({ client, url, bell, giveBack, onError: report });
    lanes.set(url, lane);
    return lane;
  }

  async function giveBack({ message, messageId, receipt, receives }: Delivery): Promise<void> {
    const next = { ...message, dedupeKey: messageId };
    if (next.kind === 'light') next.job = withReceives({ job: next.job, receives: receives - 1 });
    await mail.send(next);
    await mail.delete(receipt);
  }

  async function receiveWhile<T>(
    want: { queue: string; max: number },
    waitForJobs: () => Promise<T>,
  ): Promise<T> {
    waiting += 1;
    delays.wake();
    try {
      return await laneOf(want.queue).receiveWhile(want, waitForJobs);
    } finally {
      waiting -= 1;
    }
  }

  async function takeOrWait(want: { queue: string; max: number }): Promise<Delivery[]> {
    const lane = laneOf(want.queue);
    const ready = lane.take(want);
    if (ready.length > 0) return ready;
    const watcher = bell.watch(want);
    const signal = new AbortController().signal;
    await receiveWhile(want, () => watcher.wait({ ...want, ms: CLAIM_WAIT_MS, signal }));
    await watcher.close();
    return lane.take(want);
  }

  async function open(delivery: Delivery): Promise<Lease[]> {
    const lease = await modeOf(delivery.message.queue).open(delivery);
    if (!lease) return [];
    deliveries.set(lease, delivery);
    return [lease];
  }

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
      report(error);
      return isTracked(queue);
    }
  }

  async function stop(): Promise<void> {
    await Promise.all([delays, ...lanes.values()].map((poller) => poller.stop()));
  }

  return {
    name: 'sqs',
    capabilities: {
      priority: false,
      maxDelayMs: Number.POSITIVE_INFINITY,
      maxPayloadBytes: MAX_PAYLOAD_BYTES,
      batchesAdds: true,
    },

    async add(job) {
      if (job.opts.priority) throw new KiqUnsupportedError({ option: 'priority', by: 'the sqs backend' });
      return modeOf(job.queue).add(job);
    },

    async claim({ leaseMs, ...want }) {
      laneOf(want.queue).useLease(leaseMs);
      const taken = failure ? [] : await takeOrWait(want);
      const opened = await Promise.allSettled(taken.map(open));
      const leases = opened.flatMap((result) => (result.status === 'fulfilled' ? result.value : []));
      const failed = opened.find((result) => result.status === 'rejected');
      if (failed) failure = { error: failed.reason };
      if (leases.length > 0 || !failure) return leases;
      const { error } = failure;
      failure = undefined;
      throw error;
    },

    async extend({ lease, leaseMs }) {
      const delivery = heldBy(lease);
      if (!delivery) return false;
      await mail.hide({ receipt: delivery.receipt, ms: leaseMs });
      delivery.hiddenUntil = Date.now() + leaseMs;
      return true;
    },

    complete: ({ lease, result }) => settle(lease, ({ mode }) => mode.complete({ lease, result })),
    fail: ({ lease, error }) => settle(lease, ({ mode }) => mode.fail({ lease, error })),
    retry: ({ lease, ...retry }) =>
      settle(lease, ({ mode, delivery: { messageId } }) =>
        mode.requeue({ lease, dedupeKey: messageId, retry }),
      ),
    release: ({ lease }) =>
      settle(lease, ({ mode, delivery: { messageId } }) => mode.requeue({ lease, dedupeKey: messageId })),

    remove: async (ref) => rowsFor({ ...ref, option: 'cancelling a job' }).remove(ref),
    get: async (ref) => rowsFor({ ...ref, option: 'reading a job' }).get(ref),
    counts: async (args) => rowsFor({ ...args, option: 'counting jobs' }).counts(args),
    rateLimit: async (limit) => rowsFor({ option: 'a rate limit' }).rateLimit(limit),

    async list(args) {
      const option = `listing ${args.state} jobs`;
      return rowsFor(args.state === 'failed' ? { option } : { ...args, option }).list(args);
    },

    watch({ queue }) {
      const watcher = bell.watch({ queue });
      watchers += 1;
      return {
        wait: (args) => receiveWhile({ queue, max: args.max }, () => watcher.wait(args)),
        async close() {
          await watcher.close();
          watchers -= 1;
          if (watchers === 0) await stop();
        },
      };
    },

    close: stop,
  };
}

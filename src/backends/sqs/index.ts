import { randomUUID } from 'node:crypto';
import type { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import type { SQSClient } from '@aws-sdk/client-sqs';
import { createBell } from '../../bell.js';
import { KiqUnsupportedError } from '../../errors.js';
import type { Backend } from '../../types.js';
import { createDelays } from './delays.js';
import { MAX_PAYLOAD_BYTES } from './item.js';
import { createLane, type Delivery, type Lane, type Want } from './lane.js';
import { createLeases } from './leases.js';
import { createLevels, receiveInOrder } from './levels.js';
import { lightMode } from './light.js';
import { createMail } from './mail.js';
import { type Mode, withReceives } from './mode.js';
import { createRows, type Rows } from './rows.js';
import type { SnsEvents } from './sns.js';
import { trackedMode } from './tracked.js';

export { tableDefinition, ttlAttribute } from './table.js';

export interface SqsTrackingOptions {
  client: DynamoDBClient;
  table: string;
  except?: readonly string[];
  /**
   * Allows `keepCompletedCount` and `keepFailedCount`. Needs an index and the permission to query it. Each
   * finished job with a count costs three more writes.
   */
  keepCounts?: boolean;
}

export interface SqsBackendOptions {
  client: SQSClient;
  /** The FIFO queue of a kiq queue. Quiet kiq queues can share one. `level` is 0 without `priorities`. */
  jobsUrl: (queue: string, level: number) => string;
  /** Splits a queue into levels. `[1, 10]` makes three: up to 1, up to 10, and the rest. */
  priorities?: Record<string, readonly number[]>;
  /** One standard queue for the delayed jobs of every kiq queue. */
  delaysUrl: string;
  /** The FIFO dead-letter queue of a kiq queue. Gets a copy of each job that fails for good. */
  deadLettersUrl?: (queue: string) => string;
  /** Keeps a row per job in DynamoDB, for everything SQS can't tell. `except` lists queues to leave out. */
  tracking?: SqsTrackingOptions;
  /** `snsEvents()` of `@vonsteer/kiq/sns`, for `kiq.events()`. Costs extra and needs more permissions. */
  events?: SnsEvents;
}

/** The attributes of the FIFO queues that `jobsUrl` and `deadLettersUrl` return. */
export const jobsQueueAttributes: Record<string, string> = {
  FifoQueue: 'true',
  DeduplicationScope: 'messageGroup',
  FifoThroughputLimit: 'perQueue',
  MessageRetentionPeriod: '1209600',
  MaximumMessageSize: '1048576',
};

const CLAIM_WAIT_MS = 100;

/** Sends jobs through SQS, and keeps their state in DynamoDB for the queues that are tracked. */
export function sqsBackend(options: SqsBackendOptions): Backend {
  const { client, delaysUrl, deadLettersUrl, tracking, events } = options;
  const levels = createLevels(options);
  const mail = createMail({ client, jobsUrl: levels.urlOf, delaysUrl, deadLettersUrl });
  const bell = createBell();
  const lanes = new Map<string, Lane>();
  let waiting = 0;
  let watchers = 0;
  let failure: { error: unknown } | undefined;

  /** The next claim throws the error, so it reaches the worker's `error` event. */
  function report(error: unknown): void {
    failure = { error };
    bell.ringAll();
  }

  const rows = tracking && createRows({ ...tracking, onError: report });
  const light = lightMode({ mail, rows });
  const tracked = rows && trackedMode({ mail, rows });
  const delays = createDelays({ client, url: delaysUrl, mail, isWanted: () => waiting > 0, onError: report });

  function isTracked(queue: string): boolean {
    return tracking !== undefined && !tracking.except?.includes(queue);
  }

  function modeOf(queue: string): Mode {
    return tracked && isTracked(queue) ? tracked : light;
  }

  const { open, ...leaseMethods } = createLeases({ mail, isTracked, modeOf, onError: report });

  function rowsFor({ queue, option }: { queue?: string; option: string }): Rows {
    if (rows && (queue === undefined || isTracked(queue))) return rows;
    throw new KiqUnsupportedError({ option, by: 'the sqs backend without tracking' });
  }

  function lanesOf(queue: string): Lane[] {
    return levels.urlsOf(queue).map((url) => {
      const lane = lanes.get(url) ?? createLane({ client, url, bell, giveBack, onError: report });
      lanes.set(url, lane);
      return lane;
    });
  }

  async function giveBack({ message, messageId, group, receipt, receives }: Delivery): Promise<void> {
    const next = { ...message, dedupeKey: messageId };
    if (next.kind === 'light') next.job = withReceives({ job: next.job, receives: receives - 1 });
    await mail.send(next, group);
    await mail.delete(receipt);
  }

  async function receiveWhile<T>(want: Want, waitForJobs: () => Promise<T>): Promise<T> {
    waiting += 1;
    delays.wake();
    const stopReceiving = receiveInOrder({ lanes: lanesOf(want.queue), want });
    try {
      return await waitForJobs();
    } finally {
      stopReceiving();
      waiting -= 1;
    }
  }

  function take({ queue, max }: Want): Delivery[] {
    const taken: Delivery[] = [];
    for (const lane of lanesOf(queue)) taken.push(...lane.take({ queue, max: max - taken.length }));
    return taken;
  }

  async function takeOrWait(want: Want): Promise<Delivery[]> {
    const ready = take(want);
    if (ready.length > 0) return ready;
    const watcher = bell.watch(want);
    const signal = new AbortController().signal;
    await receiveWhile(want, () => watcher.wait({ ...want, ms: CLAIM_WAIT_MS, signal }));
    await watcher.close();
    return take(want);
  }

  async function stop(): Promise<void> {
    await Promise.all([delays, ...lanes.values()].map((poller) => poller.stop()));
  }

  return {
    name: 'sqs',
    capabilities: {
      priority: options.priorities !== undefined,
      maxDelayMs: Number.POSITIVE_INFINITY,
      maxPayloadBytes: MAX_PAYLOAD_BYTES,
      deduplication: tracking !== undefined,
      flows: tracking !== undefined,
      keepCounts: tracking?.keepCounts === true,
      batchesAdds: true,
      events: events !== undefined,
    },

    async add(job) {
      if (job.opts.priority && !levels.has(job.queue)) {
        const by = `the sqs backend without priorities for queue ${job.queue}`;
        throw new KiqUnsupportedError({ option: 'priority', by });
      }
      if (job.opts.deduplication) rowsFor({ ...job, option: 'deduplication' });
      if (!job.children) return modeOf(job.queue).add(job);
      const parents = rowsFor({ ...job, option: 'a job with children' });
      return { id: job.id, created: await parents.add({ job, version: randomUUID() }) };
    },

    async claim({ leaseMs, ...want }) {
      for (const lane of lanesOf(want.queue)) lane.useLease(leaseMs);
      const taken = failure ? [] : await takeOrWait(want);
      const left = { ...want, max: want.max - taken.length };
      const opened = await receiveWhile(left, () => Promise.allSettled(taken.map(open)));
      const leases = opened.flatMap((result) => (result.status === 'fulfilled' ? result.value : []));
      const failed = opened.find((result) => result.status === 'rejected');
      if (failed) failure = { error: failed.reason };
      if (leases.length > 0 || !failure) return leases;
      const { error } = failure;
      failure = undefined;
      throw error;
    },

    ...leaseMethods,
    remove: async (ref) => rowsFor({ ...ref, option: 'cancelling a job' }).remove(ref),
    runNow: async (ref) => modeOf(ref.queue).runNow({ ref, rows: rowsFor({ option: 'running a job now' }) }),
    get: async (ref) => rowsFor({ ...ref, option: 'reading a job' }).get(ref),
    counts: async (args) => rowsFor({ ...args, option: 'counting jobs' }).counts(args),
    rateLimit: async (limit) => rowsFor({ option: 'a rate limit' }).rateLimit(limit),

    setPaused: async (args) => rowsFor({ option: 'pausing a queue' }).setPaused(args),
    pausedQueues: async () => rows?.pausedQueues() ?? [],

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

    ...(rows && { children: rows.children }),
    ...(events && { events }),
    async close() {
      await Promise.all([stop(), events?.close()]);
    },
  };
}

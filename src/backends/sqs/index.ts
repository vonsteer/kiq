import type { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import type { SQSClient } from '@aws-sdk/client-sqs';
import { KiqUnsupportedError } from '../../errors.js';
import type { Backend, Lease } from '../../types.js';
import { collectLeases, keepLeases } from '../dynamodb/leases.js';
import { createStore, MAX_PAYLOAD_BYTES } from '../dynamodb/store.js';
import { take } from '../dynamodb/take.js';
import { createMessages, decodeRef, type ReceivedMessage } from './messages.js';

export interface SqsBackendOptions {
  sqs: SQSClient;
  dynamo: DynamoDBClient;
  table: string;
  /** Every kiq queue needs its own standard SQS queue. */
  queueUrl: (queue: string) => string;
  waitTimeSeconds?: number;
}

const MAX_DELAY_MS = 14 * 86_400_000;
const LOST_AFTER_MS = 60_000;
const RESEND_BATCH = 10;

/** Hands out jobs through SQS and keeps them in a DynamoDB table, created from `tableDefinition`. */
export function sqsBackend(options: SqsBackendOptions): Backend {
  const { sqs, dynamo, table, queueUrl, waitTimeSeconds = 20 } = options;
  const store = createStore({ client: dynamo, table });
  const messages = createMessages({ sqs, queueUrl, waitTimeSeconds });
  const receiptHandles = new WeakMap<Lease, string>();

  async function claimMessage(args: {
    queue: string;
    message: ReceivedMessage;
    leaseMs: number;
  }): Promise<Lease | null> {
    const { queue, leaseMs } = args;
    const { receiptHandle, body } = args.message;
    const receivedAt = Date.now();
    const ref = decodeRef(body);
    if (ref.queue !== queue) {
      throw new KiqUnsupportedError({ option: 'one SQS queue for several queues', by: 'the sqs backend' });
    }
    const job = await store.findOpen(ref);
    if (!job) {
      await messages.remove({ queue, receiptHandle });
      return null;
    }
    if (job.availableAt > Date.now()) {
      await messages.hide({ queue, receiptHandle, until: job.availableAt, receivedAt });
      return null;
    }
    const lease = await store.claim({ queue, candidate: job, leaseMs });
    if (lease) receiptHandles.set(lease, receiptHandle);
    return lease;
  }

  async function resendLostMessages(queue: string): Promise<void> {
    const lost = store.dueJobs({
      queue,
      priorities: [0],
      at: Date.now() - LOST_AFTER_MS,
      pageSize: RESEND_BATCH,
    });
    const jobs = await take({ from: lost, count: RESEND_BATCH });
    await Promise.all(jobs.map(({ id }) => messages.send({ job: { queue, id }, runAt: 0 })));
  }

  async function hideUntil({ lease, until }: { lease: Lease; until: number }): Promise<void> {
    const receiptHandle = receiptHandles.get(lease);
    const { queue, startedAt = 0 } = lease.job;
    if (receiptHandle) await messages.hide({ queue, receiptHandle, until, receivedAt: startedAt });
  }

  async function removeMessage(lease: Lease): Promise<void> {
    const receiptHandle = receiptHandles.get(lease);
    if (receiptHandle) await messages.remove({ queue: lease.job.queue, receiptHandle });
  }

  return {
    ...store,
    name: 'sqs',
    capabilities: { priority: false, maxDelayMs: MAX_DELAY_MS, maxPayloadBytes: MAX_PAYLOAD_BYTES },

    async add(job) {
      if (job.opts.priority) throw new KiqUnsupportedError({ option: 'priority', by: 'the sqs backend' });
      const version = await store.add(job);
      if (version === null) return { id: job.id, created: false };
      try {
        await messages.send({ job, runAt: job.runAt });
      } catch (error) {
        await store.undoAdd({ job, version });
        throw error;
      }
      return { id: job.id, created: true };
    },

    async claim({ queue, max, leaseMs, signal }) {
      const received = await messages.receive({ queue, max, leaseMs, ...(signal ? { signal } : {}) });
      if (received.length === 0 && !signal?.aborted) await resendLostMessages(queue);
      const claims = received.map((message) => claimMessage({ queue, message, leaseMs }));
      return keepLeases((leases) => collectLeases({ into: leases, claims }));
    },

    async extend({ lease, leaseMs }) {
      const held = await store.extend({ lease, leaseMs });
      if (held) await hideUntil({ lease, until: Date.now() + leaseMs });
      return held;
    },

    async complete({ lease, result }) {
      const held = await store.complete({ lease, result });
      if (held) await removeMessage(lease);
      return held;
    },

    async retry({ lease, error, runAt }) {
      const held = await store.retry({ lease, error, runAt });
      if (held) await hideUntil({ lease, until: runAt });
      return held;
    },

    async fail({ lease, error }) {
      const held = await store.fail({ lease, error });
      if (held) await removeMessage(lease);
      return held;
    },

    async release({ lease }) {
      const held = await store.release({ lease });
      if (held) await hideUntil({ lease, until: 0 });
      return held;
    },

    async close() {},
  };
}

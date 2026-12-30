import type { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { createBell } from '../../bell.js';
import type { Backend, WakeUp } from '../../types.js';
import { collectLeases, keepLeases } from './leases.js';
import { createPriorities } from './priorities.js';
import { createStore, MAX_PAYLOAD_BYTES } from './store.js';
import { take } from './take.js';

export { tableDefinition, ttlAttribute } from './table.js';

export interface DynamoBackendOptions {
  client: DynamoDBClient;
  table: string;
  /** Wakes idle workers in other processes, for example `sqsWakeUp` from `@vonsteer/kiq/sqs`. */
  wakeUp?: WakeUp;
}

const MIN_PAGE = 10;

/** Keeps jobs in one DynamoDB table, created from `tableDefinition`. */
export function dynamoBackend(options: DynamoBackendOptions): Backend {
  const { client, table, wakeUp = createBell() } = options;
  const store = createStore({ client, table });
  const priorities = createPriorities({ dynamo: store.dynamo, table });

  return {
    ...store,
    name: 'dynamodb',
    capabilities: {
      priority: true,
      maxDelayMs: Number.POSITIVE_INFINITY,
      maxPayloadBytes: MAX_PAYLOAD_BYTES,
    },

    async add(job) {
      await priorities.remember({ queue: job.queue, priority: job.opts.priority });
      const created = await store.add(job);
      if (created) await wakeUp.ring(job);
      return { id: job.id, created };
    },

    async retry(args) {
      const held = await store.retry(args);
      if (held) await wakeUp.ring(args.lease.job);
      return held;
    },

    async release(args) {
      const held = await store.release(args);
      if (held) await wakeUp.ring(args.lease.job);
      return held;
    },

    claim: ({ queue, max, leaseMs }) =>
      keepLeases(async (leases) => {
        const due = store.dueJobs({
          queue,
          priorities: await priorities.inUse(queue),
          at: Date.now(),
          pageSize: Math.max(max, MIN_PAGE),
        });
        while (leases.length < max) {
          const candidates = await take({ from: due, count: max - leases.length });
          if (candidates.length === 0) return;
          const claims = candidates.map((candidate) => store.claim({ queue, candidate, leaseMs }));
          await collectLeases({ into: leases, claims });
        }
      }),

    async nextRunAt({ queue }) {
      return store.firstRunAt({ queue, priorities: await priorities.inUse(queue) });
    },

    watch: wakeUp.watch,

    async close() {},
  };
}

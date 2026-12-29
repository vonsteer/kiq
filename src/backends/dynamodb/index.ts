import type { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import type { Backend } from '../../types.js';
import { collectLeases, keepLeases } from './leases.js';
import { createPriorities } from './priorities.js';
import { createStore, MAX_PAYLOAD_BYTES } from './store.js';
import { take } from './take.js';

export { tableDefinition, ttlAttribute } from './table.js';

export interface DynamoBackendOptions {
  client: DynamoDBClient;
  table: string;
}

const MIN_PAGE = 10;

/** Keeps jobs in one DynamoDB table, created from `tableDefinition`. */
export function dynamoBackend({ client, table }: DynamoBackendOptions): Backend {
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
      return { id: job.id, created: (await store.add(job)) !== null };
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

    async close() {},
  };
}

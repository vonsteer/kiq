import { AsyncLocalStorage } from 'node:async_hooks';
import type { PoolClient } from 'pg';

export type Queryable = Pick<PoolClient, 'query'>;

export interface Transactions {
  /** The client of the transaction this code runs in, if any. */
  current(): Queryable | undefined;
  run<T>(client: Queryable, fn: () => Promise<T>): Promise<T>;
}

/** Work that outlives `fn`, such as a timer, goes back to the pool, because the client is not ours anymore. */
export function trackTransactions(): Transactions {
  const storage = new AsyncLocalStorage<{ client: Queryable | undefined }>();
  return {
    current: () => storage.getStore()?.client,
    async run(client, fn) {
      const transaction: { client: Queryable | undefined } = { client };
      try {
        return await storage.run(transaction, fn);
      } finally {
        transaction.client = undefined;
      }
    },
  };
}

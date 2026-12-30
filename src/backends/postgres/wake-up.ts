import type { Pool } from 'pg';
import { createBell } from '../../bell.js';
import { createRemoteBell } from '../../remote-bell.js';
import type { WakeUp } from '../../types.js';
import type { Listen } from './listener.js';
import { createNotifier } from './notifier.js';
import notifySql from './notify.sql';
import type { Transactions } from './transaction.js';

/** Wakes workers with NOTIFY. */
export function postgresWakeUp(args: {
  pool: Pool;
  schema: string;
  transactions: Transactions;
  listen: Listen;
}): WakeUp {
  const { pool, schema, transactions, listen } = args;
  const notify = createNotifier({ pool, sql: notifySql });
  const addressOf = (queue: string): string => `${schema} ${queue}`;
  const local = pool.options.max > 1 ? undefined : createBell();
  const remote = createRemoteBell({
    subscribe: ({ queue, onMessage, onLost }) =>
      listen({
        channel: 'kiq_jobs',
        onMessage(address) {
          if (address === addressOf(queue)) onMessage(address);
        },
        onLost,
      }),
  });

  return {
    async ring({ queue }) {
      const client = transactions.current();
      if (client) return void (await client.query(notifySql, [[addressOf(queue)]]));
      await local?.ring({ queue });
      await notify(addressOf(queue)).catch(() => {});
    },
    watch: (local ?? remote).watch,
  };
}

import type { Pool } from 'pg';
import { createBell } from '../../bell.js';
import type { WakeUp } from '../../types.js';
import listenSql from './listen.sql';
import notifySql from './notify.sql';
import type { Transactions } from './transaction.js';

type Disconnect = () => void;

/** Wakes workers with NOTIFY. Listening holds one connection of the pool while a worker runs. */
export function postgresWakeUp(args: { pool: Pool; schema: string; transactions: Transactions }): WakeUp {
  const { pool, schema, transactions } = args;
  const bell = createBell();
  const notify = createNotifier(pool);
  const canListen = pool.options.max > 1;
  let watchers = 0;
  let listening: Promise<Disconnect> | undefined;
  let failure: { error: unknown } | undefined;

  const addressOf = (queue: string): string => `${schema} ${queue}`;

  async function connect(): Promise<Disconnect> {
    const client = await pool.connect();
    let connected = true;
    const disconnect = (): void => {
      if (connected) client.release(true);
      connected = false;
    };
    client.on('error', () => {
      listening = undefined;
      disconnect();
    });
    client.on('notification', ({ payload }) => bell.ring({ queue: String(payload) }));
    try {
      await client.query(listenSql);
    } catch (error) {
      disconnect();
      throw error;
    }
    client.on('error', () => bell.ringAll());
    bell.ringAll();
    return disconnect;
  }

  function listen(): Promise<Disconnect> {
    const connecting = connect();
    connecting.catch((error) => {
      listening = undefined;
      failure = { error };
      bell.ringAll();
    });
    return connecting;
  }

  function throwFailure(): void {
    if (!failure) return;
    const { error } = failure;
    failure = undefined;
    throw error;
  }

  return {
    async ring({ queue }) {
      const client = transactions.current();
      if (client) return void (await client.query(notifySql, [[addressOf(queue)]]));
      if (!canListen) await bell.ring({ queue: addressOf(queue) });
      await notify(addressOf(queue));
    },

    watch({ queue }) {
      const watcher = bell.watch({ queue: addressOf(queue) });
      watchers += 1;
      return {
        async wait(args) {
          if (canListen) listening ??= listen();
          const woken = await watcher.wait(args);
          throwFailure();
          return woken;
        },
        async close() {
          await watcher.close();
          watchers -= 1;
          if (watchers > 0) return;
          listening?.then((disconnect) => disconnect()).catch(() => {});
          listening = undefined;
        },
      };
    },
  };
}

/** NOTIFY takes a lock on the whole database, so calls that come in during one share the next. */
function createNotifier(pool: Pool): (address: string) => Promise<void> {
  const addresses = new Set<string>();
  let running = Promise.resolve();
  let next: Promise<void> | undefined;

  async function send(): Promise<void> {
    next = undefined;
    const batch = [...addresses];
    addresses.clear();
    await pool.query(notifySql, [batch]).catch(() => {});
  }

  return (address) => {
    addresses.add(address);
    next ??= running.then(() => {
      running = send();
      return running;
    });
    return next;
  };
}

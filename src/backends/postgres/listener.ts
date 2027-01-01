import type { Pool, PoolClient } from 'pg';
import type { Subscription } from '../../types.js';

interface Listener {
  channel: string;
  onMessage: (payload: string) => void;
  onLost: () => void;
}

export type Listen = (listener: Listener) => Subscription;

interface Connection {
  client: PoolClient;
  disconnect(): void;
}

/** Listens on one connection of the pool, which it holds while anybody listens. */
export function createListen(pool: Pool): Listen {
  const listeners = new Map<Listener, { isReady: boolean }>();
  let connection: Promise<Connection> | undefined;

  async function connect(): Promise<Connection> {
    const client = await pool.connect();
    let connected = true;
    const disconnect = (): void => {
      connected = false;
      client.release(true);
    };
    client.on('error', () => {
      if (!connected) return;
      connection = undefined;
      disconnect();
      dropReady();
    });
    client.on('notification', ({ channel, payload = '' }) => {
      for (const listener of listeners.keys()) if (listener.channel === channel) listener.onMessage(payload);
    });
    return { client, disconnect };
  }

  function dropReady(): void {
    const lost = [...listeners].filter(([, { isReady }]) => isReady).map(([listener]) => listener);
    for (const listener of lost) listeners.delete(listener);
    for (const listener of lost) listener.onLost();
  }

  function close(listener: Listener): void {
    listeners.delete(listener);
    if (listeners.size > 0) return;
    connection?.then(({ disconnect }) => disconnect()).catch(() => {});
    connection = undefined;
  }

  async function start(listener: Listener): Promise<void> {
    const state = { isReady: false };
    listeners.set(listener, state);
    connection ??= connect();
    try {
      const { client } = await connection;
      await client.query(`LISTEN ${listener.channel}`);
      state.isReady = true;
    } catch (error) {
      close(listener);
      throw error;
    }
  }

  return (listener) => ({ ready: start(listener), close: () => close(listener) });
}

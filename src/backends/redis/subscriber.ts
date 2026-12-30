import type { Subscription } from '../../types.js';
import type { RedisClient, RedisSubscriber } from './client.js';

interface Listener {
  channel: string;
  onMessage: (message: string) => void;
}

/** Subscribes on a second connection, which is open while anybody listens and reconnects by itself. */
export function createSubscriber(client: RedisClient): (listener: Listener) => Subscription {
  const listeners = new Set<Listener>();
  let connection: RedisSubscriber | undefined;

  function connect(): RedisSubscriber {
    const opened = client.duplicate();
    opened.options.enableOfflineQueue = true;
    opened.on('error', () => {});
    opened.on('message', (channel, message) => {
      for (const listener of listeners) if (listener.channel === channel) listener.onMessage(message);
    });
    return opened;
  }

  function close(listener: Listener): void {
    listeners.delete(listener);
    if (listeners.size > 0) return;
    connection?.disconnect();
    connection = undefined;
  }

  return (listener) => {
    listeners.add(listener);
    connection ??= connect();
    const ready = connection.subscribe(listener.channel).then(
      () => {},
      (error) => {
        close(listener);
        throw error;
      },
    );
    return { ready, close: () => close(listener) };
  };
}

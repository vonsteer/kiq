import { createBell } from '../../bell.js';
import type { WakeUp } from '../../types.js';
import type { RedisClient } from './scripts.js';

/** Hears the PUBLISH of the scripts, on a second connection that is open while a worker runs. */
export function redisWakeUp(args: {
  client: RedisClient;
  channelOf: (queue: string) => string;
}): Pick<WakeUp, 'watch'> {
  const { client, channelOf } = args;
  const bell = createBell();
  const channels = new Set<string>();
  let watchers = 0;
  let subscriber: RedisClient | undefined;
  let failure: { error: unknown } | undefined;

  function connect(): RedisClient {
    const source: { duplicate(): RedisClient } = client;
    const connection = source.duplicate();
    connection.options.enableOfflineQueue = true;
    connection.on('error', () => {});
    connection.on('message', (channel: string) => bell.ring({ queue: channel }));
    return connection;
  }

  async function subscribe(channel: string): Promise<void> {
    subscriber ??= connect();
    const connection = subscriber;
    channels.add(channel);
    try {
      await connection.subscribe(channel);
    } catch (error) {
      if (connection !== subscriber) return;
      channels.delete(channel);
      failure = { error };
    }
    await bell.ring({ queue: channel });
  }

  function throwFailure(): void {
    if (!failure) return;
    const { error } = failure;
    failure = undefined;
    throw error;
  }

  return {
    watch({ queue }) {
      const channel = channelOf(queue);
      const watcher = bell.watch({ queue: channel });
      watchers += 1;
      return {
        async wait(wait) {
          if (!channels.has(channel)) void subscribe(channel);
          const woken = await watcher.wait(wait);
          throwFailure();
          return woken;
        },
        async close() {
          await watcher.close();
          watchers -= 1;
          if (watchers > 0) return;
          const connection = subscriber;
          subscriber = undefined;
          channels.clear();
          connection?.disconnect();
        },
      };
    },
  };
}

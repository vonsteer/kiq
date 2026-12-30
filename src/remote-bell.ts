import { createBell } from './bell.js';
import type { EventBus, Subscription, WakeUp } from './types.js';

/** A bell that other processes ring too. It listens from the first wait until the last watcher closes. */
export function createRemoteBell({ subscribe }: Pick<EventBus, 'subscribe'>): WakeUp {
  const bell = createBell();
  const subscriptions = new Map<string, Subscription>();
  let watchers = 0;
  let failure: { error: unknown } | undefined;

  function listen(queue: string): void {
    const ring = (): Promise<void> => bell.ring({ queue });
    const onLost = (): void => {
      subscriptions.delete(queue);
      void ring();
    };
    const subscription = subscribe({ queue, onMessage: ring, onLost });
    subscriptions.set(queue, subscription);
    void subscription.ready
      .catch((error) => {
        if (subscriptions.get(queue) !== subscription) return;
        subscriptions.delete(queue);
        failure = { error };
      })
      .then(ring);
  }

  function throwFailure(): void {
    if (!failure) return;
    const { error } = failure;
    failure = undefined;
    throw error;
  }

  return {
    ring: bell.ring,

    watch({ queue }) {
      const watcher = bell.watch({ queue });
      watchers += 1;
      return {
        async wait(args) {
          if (!subscriptions.has(queue)) listen(queue);
          const woken = await watcher.wait(args);
          throwFailure();
          return woken;
        },
        async close() {
          await watcher.close();
          watchers -= 1;
          if (watchers > 0) return;
          for (const subscription of subscriptions.values()) subscription.close();
          subscriptions.clear();
        },
      };
    },
  };
}

import { sleep } from './timers.js';
import type { WakeUp } from './types.js';

export interface Bell extends WakeUp {
  ringAll(): void;
}

/** Wakes the workers of this process. A ring that nobody waits for is kept for the next wait. */
export function createBell(): Bell {
  const listeners = new Set<{ queue: string; ring(): void }>();

  return {
    async ring({ queue }) {
      for (const listener of listeners) if (listener.queue === queue) listener.ring();
    },

    ringAll() {
      for (const listener of listeners) listener.ring();
    },

    watch({ queue }) {
      let rung = false;
      let stopWaiting = (): void => {};
      const listener = {
        queue,
        ring(): void {
          rung = true;
          stopWaiting();
        },
      };
      listeners.add(listener);
      return {
        async wait({ ms, signal }) {
          if (!rung && !signal.aborted) {
            const waiting = new AbortController();
            stopWaiting = () => waiting.abort();
            signal.addEventListener('abort', stopWaiting, { once: true });
            await sleep(ms, waiting.signal);
            signal.removeEventListener('abort', stopWaiting);
          }
          const woken = rung;
          rung = false;
          return woken;
        },
        async close() {
          listeners.delete(listener);
        },
      };
    },
  };
}

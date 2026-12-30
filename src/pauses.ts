import { sleep } from './timers.js';
import type { Backend } from './types.js';

/** Knows which queues are paused, for every worker of this process. */
export interface Pauses {
  isPaused(queue: string): boolean;
  set(args: { queue: string; paused: boolean }): Promise<void>;
  /** Calls `onChange` once the paused queues are known, and after every look at them. */
  watch(onChange: () => void): { stop(): Promise<void> };
}

const LOOK_EVERY_MS = 5_000;

/** One request every few seconds covers all queues, so a pause costs almost nothing while nobody uses it. */
export function createPauses(args: { backend: Backend; onError: (error: unknown) => void }): Pauses {
  const { backend, onError } = args;
  const listeners = new Set<() => void>();
  let paused = new Set<string>();
  let polling: { done: Promise<void>; abort: AbortController } | undefined;
  let looks = 0;

  async function look(): Promise<void> {
    looks += 1;
    const current = looks;
    try {
      const queues = await backend.pausedQueues();
      if (current !== looks) return;
      paused = new Set(queues);
    } catch (error) {
      onError(error);
    }
    for (const listener of listeners) listener();
  }

  async function poll(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      await look();
      await sleep(LOOK_EVERY_MS, signal);
    }
  }

  function startPolling(): void {
    const abort = new AbortController();
    polling = { abort, done: poll(abort.signal) };
  }

  return {
    isPaused: (queue) => paused.has(queue),

    async set(change) {
      await backend.setPaused(change);
      if (polling) await look();
    },

    watch(onChange) {
      listeners.add(onChange);
      if (polling) void look();
      else startPolling();
      return {
        async stop() {
          listeners.delete(onChange);
          if (listeners.size > 0) return;
          const stopped = polling;
          polling = undefined;
          stopped?.abort.abort();
          await stopped?.done;
        },
      };
    },
  };
}

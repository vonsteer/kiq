import type { EventBus } from '../types.js';

export function createMemoryEvents(): EventBus {
  const listeners = new Set<Parameters<EventBus['subscribe']>[0]>();
  return {
    async publish({ queue, message }) {
      for (const listener of listeners) if (listener.queue === queue) listener.onMessage(message);
    },
    subscribe(listener) {
      listeners.add(listener);
      return { ready: Promise.resolve(), close: () => void listeners.delete(listener) };
    },
  };
}

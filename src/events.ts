import { EventEmitter } from 'node:events';
import { decodeEvent } from './codec.js';
import { KiqUnsupportedError } from './errors.js';
import { toError } from './run-job.js';
import type { Logger } from './task.js';
import { sleep } from './timers.js';
import type {
  Backend,
  EventBus,
  FailureEvent,
  JobEvent,
  JobRecord,
  StepEvent,
  Subscription,
} from './types.js';

/** Every event has the `id`, the `queue` and the `name` of the job. */
export interface QueueEventMap {
  active: [event: StepEvent];
  completed: [event: StepEvent];
  /** An attempt failed and another one will follow. */
  retrying: [event: FailureEvent];
  failed: [event: FailureEvent];
  stalled: [event: StepEvent];
  progress: [event: StepEvent];
  /** kiq could not listen, and tries again. */
  error: [error: Error];
}

export interface Events {
  /** Never throws and never waits, because an event must not hold up its job. */
  publish(type: JobEvent['type'], job: JobRecord, error?: Error): void;
  /** Resolves when every event so far is sent or lost, after 1 s at most. */
  settled(): Promise<void>;
  listen(queue: string): QueueEvents;
}

const MAX_ERROR_LENGTH = 1_000;
const RETRY_MS = 1_000;
const SETTLE_MS = 1_000;

export function createEvents(args: { backend: Backend; isOn: boolean; log: Logger }): Events {
  const { backend, isOn, log } = args;
  const bus = isOn ? backend.events : undefined;
  const pending = new Set<Promise<void>>();
  const unsupported = new KiqUnsupportedError({ option: 'events', by: `the ${backend.name} backend` });
  if (isOn && !bus) throw unsupported;

  return {
    publish(type, { id, queue, name }, error) {
      if (!bus) return;
      const event = { type, id, queue, name, error: error?.message.slice(0, MAX_ERROR_LENGTH) };
      const sending = bus
        .publish({ queue, message: JSON.stringify(event) })
        .catch((failure) => log.error('kiq event error', failure))
        .finally(() => pending.delete(sending));
      pending.add(sending);
    },
    async settled() {
      const timer = new AbortController();
      await Promise.race([Promise.all(pending), sleep(SETTLE_MS, timer.signal)]);
      timer.abort();
    },
    listen(queue) {
      if (bus) return new QueueEvents({ bus, queue, log });
      if (!backend.events) throw unsupported;
      throw new Error('queue events need createKiq({ events: true }), here and where the workers run');
    },
  };
}

/** Hears what workers in every process do with the jobs of a queue. Create one with `kiq.events()`. */
export class QueueEvents extends EventEmitter<QueueEventMap> {
  readonly #args: { bus: EventBus; log: Logger; queue: string };
  readonly #closed: AbortController = new AbortController();
  readonly #ready: Promise<void>;
  #subscription: Subscription | undefined;

  constructor(args: { bus: EventBus; log: Logger; queue: string }) {
    super();
    this.#args = args;
    this.#ready = this.#listen();
  }

  /** Resolves when events start to come in. */
  ready(): Promise<void> {
    return this.#ready;
  }

  async close(): Promise<void> {
    this.#closed.abort();
    this.#subscription?.close();
  }

  async #listen(): Promise<void> {
    const { bus, queue } = this.#args;
    const { signal } = this.#closed;
    while (!signal.aborted) {
      this.#subscription = bus.subscribe({
        queue,
        onMessage: (message) => this.#hear(message),
        onLost: () => void this.#listen(),
      });
      try {
        await this.#subscription.ready;
        return;
      } catch (error) {
        if (!signal.aborted) this.#report(error);
      }
      await sleep(RETRY_MS, signal);
    }
  }

  #hear(message: string): void {
    try {
      const event = decodeEvent(message);
      if ('error' in event) this.emit(event.type, event);
      else this.emit(event.type, event);
    } catch (error) {
      this.#report(error);
    }
  }

  #report(error: unknown): void {
    if (this.listenerCount('error') === 0) this.#args.log.error('kiq events error', error);
    else this.emit('error', toError(error));
  }
}

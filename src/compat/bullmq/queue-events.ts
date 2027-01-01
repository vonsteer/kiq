import type { QueueEvents as KiqQueueEvents } from '../../events.js';
import type { Kiq } from '../../kiq.js';
import { assertNameAndKiq } from './queue-options.js';
import { assertSupportedKeys, type RefusingEmitter, refusingEmitter } from './unsupported.js';
import { QUEUE_EVENTS_METHODS, type QueueEventsMethod } from './unsupported-methods.js';

export interface QueueEventsOptions {
  kiq: Kiq;
  /** Has no effect, like every option below. */
  blockingTimeout?: number;
  prefix?: string;
  skipVersionCheck?: boolean;
}

/** kiq doesn't send the result, the progress or an event id to other processes. */
export interface QueueEventsMap {
  active: [args: { jobId: string; prev: string }];
  completed: [args: { jobId: string; prev: string }];
  failed: [args: { jobId: string; failedReason: string; prev: string }];
  progress: [args: { jobId: string }];
  stalled: [args: { jobId: string }];
  error: [error: Error];
}

const SUPPORTED: readonly (keyof QueueEventsOptions)[] = [
  'kiq',
  'blockingTimeout',
  'prefix',
  'skipVersionCheck',
];

const QueueEventsBase: RefusingEmitter<QueueEventsMethod> = refusingEmitter({
  methods: QUEUE_EVENTS_METHODS,
  events: ['active', 'completed', 'failed', 'progress', 'stalled', 'error'],
});

/** BullMQ's `QueueEvents` on top of `kiq.events()`. */
export class QueueEvents extends QueueEventsBase<QueueEventsMap> {
  readonly name: string;
  readonly opts: QueueEventsOptions;
  readonly #events: KiqQueueEvents;

  constructor(name: string, opts: QueueEventsOptions) {
    super();
    assertNameAndKiq(name, opts);
    assertSupportedKeys({ given: opts, supported: SUPPORTED });
    this.name = name;
    this.opts = opts;
    this.#events = opts.kiq.events({ queue: name });
    this.#forwardEvents();
  }

  waitUntilReady(): Promise<void> {
    return this.#events.ready();
  }

  close(): Promise<void> {
    return this.#events.close();
  }

  #forwardEvents(): void {
    this.#events.on('active', ({ id }) => this.emit('active', { jobId: id, prev: 'waiting' }));
    this.#events.on('completed', ({ id }) => this.emit('completed', { jobId: id, prev: 'active' }));
    this.#events.on('failed', ({ id, error }) =>
      this.emit('failed', { jobId: id, failedReason: error, prev: 'active' }),
    );
    this.#events.on('progress', ({ id }) => this.emit('progress', { jobId: id }));
    this.#events.on('stalled', ({ id }) => this.emit('stalled', { jobId: id }));
    this.#events.on('error', (error) => {
      if (this.listenerCount('error') === 0) console.error(error);
      else this.emit('error', error);
    });
  }
}

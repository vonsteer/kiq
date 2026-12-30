import { claimWithinLimit } from './claim-within-limit.js';
import { createIdle } from './idle.js';
import type { KiqRuntime } from './kiq.js';
import type { Lease } from './types.js';

export interface ConsumerOptions {
  runtime: KiqRuntime;
  queue: string;
  concurrency: number;
  leaseMs: number;
  run(lease: Lease): Promise<void>;
  giveBack(lease: Lease): Promise<void>;
  onError(error: unknown): void;
}

/** Takes jobs from one queue while it is on. */
export class Consumer {
  readonly #options: ConsumerOptions;
  readonly #running: Set<Promise<void>> = new Set();
  #consuming: AbortController | undefined;
  #finished: Promise<void> = Promise.resolve();

  constructor(options: ConsumerOptions) {
    this.#options = options;
  }

  start(): void {
    if (this.#consuming) return;
    const consuming = new AbortController();
    this.#consuming = consuming;
    this.#finished = this.#finished.then(() => this.#consume(consuming.signal));
  }

  /** Resolves when none of its jobs is running. */
  async stop(): Promise<void> {
    this.#consuming?.abort();
    this.#consuming = undefined;
    await this.#finished;
    await Promise.all(this.#running);
  }

  async #consume(signal: AbortSignal): Promise<void> {
    const { runtime, queue, concurrency, onError } = this.#options;
    const idle = createIdle({ ...runtime, queue, signal });
    const stopped = new Promise<void>((resolve) => {
      signal.addEventListener('abort', () => resolve(), { once: true });
    });
    while (!signal.aborted) {
      const free = concurrency - this.#running.size;
      if (free <= 0) {
        await Promise.race([...this.#running, stopped]);
        continue;
      }
      try {
        const lookedAt = Date.now();
        const leases = await this.#claim(free, signal);
        for (const lease of leases) this.#track(lease, signal);
        if (leases.length > 0) idle.reset();
        else await idle.wait({ max: free, lookedAt });
      } catch (error) {
        onError(error);
        await idle.backOff();
      }
    }
    await idle.close().catch(onError);
  }

  #claim(max: number, signal: AbortSignal): Promise<Lease[]> {
    const { queue, leaseMs, runtime } = this.#options;
    const { backend, rateLimits } = runtime;
    const limit = rateLimits.get(queue);
    if (!limit) return backend.claim({ queue, leaseMs, max });
    return claimWithinLimit({ queue, leaseMs, backend, limit, signal });
  }

  #track(lease: Lease, signal: AbortSignal): void {
    const { run, giveBack, onError } = this.#options;
    const work = (signal.aborted ? giveBack(lease) : run(lease))
      .catch(onError)
      .finally(() => this.#running.delete(work));
    this.#running.add(work);
  }
}

import { sleep } from './timers.js';
import type { Backend } from './types.js';

export interface Idle {
  /** Waits until there may be a job. `lookedAt` is when the claim that found nothing started. */
  wait(args: { max: number; lookedAt: number }): Promise<void>;
  /** Waits without the backend, because it just failed. */
  backOff(): Promise<void>;
  reset(): void;
  close(): Promise<void>;
}

const LOOK_AGAIN_MS = 100;

/** Decides how long a worker without jobs waits before it claims again. */
export function createIdle(args: {
  backend: Backend;
  queue: string;
  idleWait: { minMs: number; maxMs: number };
  signal: AbortSignal;
}): Idle {
  const { backend, queue, signal } = args;
  const { minMs, maxMs } = args.idleWait;
  const watcher = backend.watch({ queue });
  let idleMs = minMs;
  let lookAgain = false;

  function nextIdleMs(): number {
    const ms = idleMs;
    idleMs = Math.min(idleMs * 2, maxMs);
    return ms;
  }

  async function untilNextJob(lookedAt: number): Promise<number> {
    const runAt = (await backend.nextRunAt?.({ queue })) ?? Number.POSITIVE_INFINITY;
    return runAt > lookedAt ? Math.max(runAt - Date.now(), 0) : LOOK_AGAIN_MS;
  }

  function reset(): void {
    idleMs = minMs;
    lookAgain = false;
  }

  return {
    async wait({ max, lookedAt }) {
      if (lookAgain) {
        lookAgain = false;
        return sleep(Math.min(LOOK_AGAIN_MS, minMs), signal);
      }
      const ms = Math.min(await untilNextJob(lookedAt), nextIdleMs());
      if (!(await watcher.wait({ max, ms, signal }))) return;
      reset();
      lookAgain = true;
    },
    backOff: () => sleep(nextIdleMs(), signal),
    reset,
    close: () => watcher.close(),
  };
}

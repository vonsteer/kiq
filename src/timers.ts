const MAX_TIMER_MS = 2 ** 31 - 1;

/** `setTimeout`, but a delay over 24.8 days waits instead of firing at once. */
export function startTimer(callback: () => void, ms: number): NodeJS.Timeout {
  return setTimeout(callback, Math.min(ms, MAX_TIMER_MS));
}

/** Resolves after `ms`, or as soon as the signal aborts. */
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', finish);
      resolve();
    };
    const timer = startTimer(finish, ms);
    signal?.addEventListener('abort', finish, { once: true });
  });
}

import { KiqTimeoutError } from '../../errors.js';

/** Gives kiq's timeout error the name and message of Bull's before the worker stores and emits it. */
export function useBullTimeoutError(args: { signal: AbortSignal; timeoutMs: number | undefined }): void {
  const { signal, timeoutMs } = args;
  const rename = (): void => {
    if (!(signal.reason instanceof KiqTimeoutError)) return;
    const name = 'TimeoutError';
    const message = `Promise timed out after ${timeoutMs} milliseconds`;
    Object.assign(signal.reason, { name, message, stack: `${name}: ${message}` });
  };
  signal.addEventListener('abort', rename, { once: true });
}

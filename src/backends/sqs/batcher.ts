import type { BatchResultErrorEntry } from '@aws-sdk/client-sqs';
import { sleep } from '../../timers.js';

const MAX_ENTRIES = 10;
const MAX_BYTES = 1_000_000;
const MAX_RETRIES = 6;
const RETRY_MS = 100;

interface Pending<Entry> {
  entry: Entry;
  bytes: number;
  resolve(): void;
  reject(error: unknown): void;
}

/**
 * Puts calls that come within `lingerMs` of each other in one request, because SQS bills per request.
 * Sends the entries again that SQS throttled, because the SDK only does that for a whole request.
 */
export function createBatcher<Entry extends object>(args: {
  lingerMs: number;
  send(entries: (Entry & { Id: string })[]): Promise<{ Failed?: BatchResultErrorEntry[] | undefined }>;
}): (entry: Entry, bytes?: number) => Promise<void> {
  let pending: Pending<Entry>[] = [];
  let timer: NodeJS.Timeout | undefined;

  function flush(): void {
    clearTimeout(timer);
    timer = undefined;
    const batch = pending;
    pending = [];
    void deliver(batch);
  }

  /** The errors, by the position of the entry. */
  async function trySend(batch: Pending<Entry>[]): Promise<Map<number, unknown>> {
    try {
      const entries = batch.map(({ entry }, index) => ({ ...entry, Id: String(index) }));
      const { Failed = [] } = await args.send(entries);
      return new Map(Failed.map((failed) => [Number(failed.Id), toError(failed)]));
    } catch (error) {
      return new Map(batch.map((_, index) => [index, error]));
    }
  }

  async function deliver(batch: Pending<Entry>[], tries = 0): Promise<void> {
    const errors = await trySend(batch);
    const again = batch.filter((_, index) => tries < MAX_RETRIES && isThrottled(errors.get(index)));
    for (const [index, waiting] of batch.entries()) {
      if (again.includes(waiting)) continue;
      if (errors.has(index)) waiting.reject(errors.get(index));
      else waiting.resolve();
    }
    if (again.length === 0) return;
    await sleep(RETRY_MS * 2 ** tries * (0.5 + Math.random() / 2));
    await deliver(again, tries + 1);
  }

  return (entry, bytes = 0) =>
    new Promise((resolve, reject) => {
      const used = pending.reduce((total, waiting) => total + waiting.bytes, 0);
      if (used > 0 && used + bytes > MAX_BYTES) flush();
      pending.push({ entry, bytes, resolve, reject });
      if (pending.length === MAX_ENTRIES) flush();
      else timer ??= setTimeout(flush, args.lingerMs);
    });
}

function toError({ Code, Message }: BatchResultErrorEntry): Error {
  return Object.assign(new Error(`SQS refused a message: ${Code} ${Message}`), { name: String(Code) });
}

function isThrottled(error: unknown): boolean {
  return error instanceof Error && error.name === 'RequestThrottled';
}

import type { BatchResultErrorEntry } from '@aws-sdk/client-sqs';

const MAX_ENTRIES = 10;
const MAX_BYTES = 1_000_000;

interface Pending<Entry> {
  entry: Entry;
  bytes: number;
  resolve(): void;
  reject(error: unknown): void;
}

/** Puts calls that come within `lingerMs` of each other in one request, because SQS bills per request. */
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

  async function deliver(batch: Pending<Entry>[]): Promise<void> {
    try {
      const entries = batch.map(({ entry }, index) => ({ ...entry, Id: String(index) }));
      const { Failed = [] } = await args.send(entries);
      for (const { Id, Code, Message } of Failed) {
        batch[Number(Id)]?.reject(new Error(`SQS refused a message: ${Code} ${Message}`));
      }
      for (const { resolve } of batch) resolve();
    } catch (error) {
      for (const { reject } of batch) reject(error);
    }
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

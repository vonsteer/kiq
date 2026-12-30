import { randomUUID } from 'node:crypto';
import { parseJson } from './codec.js';
import { KiqPayloadTooLargeError, KiqUnsupportedError } from './errors.js';
import type { Backend, JobRecord, JobRef, PayloadStore } from './types.js';

interface Pointer {
  $kiq: string;
}

export interface Payloads {
  /** Returns what the backend should store: the value, or a pointer to it. */
  offload(args: { ref: JobRef; value: unknown; usedBytes?: number }): Promise<unknown>;
  load(stored: unknown): Promise<unknown>;
  loadRecord(job: JobRecord): Promise<JobRecord>;
}

export function createPayloads(args: { backend: Backend; store?: PayloadStore }): Payloads {
  const { backend, store } = args;
  const limit = backend.capabilities.maxPayloadBytes;

  async function load(stored: unknown): Promise<unknown> {
    if (!isPointer(stored)) return stored;
    if (!store)
      throw new KiqUnsupportedError({ option: 'an offloaded payload', by: 'kiq without a payloadStore' });
    return parseJson(await store.get({ key: stored.$kiq }));
  }

  return {
    load,

    async offload({ ref, value, usedBytes = 0 }) {
      if (isPointer(value))
        throw new KiqUnsupportedError({ option: 'a payload of the form { $kiq }', by: 'kiq' });
      const body = JSON.stringify(value) ?? 'null';
      const bytes = Buffer.byteLength(body);
      if (store && (bytes > store.thresholdBytes || bytes + usedBytes > limit)) {
        const key = [ref.queue, ref.id, randomUUID()].map(encodeURIComponent).join('/');
        await store.put({ key, body });
        return { $kiq: key };
      }
      if (bytes + usedBytes > limit) throw new KiqPayloadTooLargeError({ bytes, limit: limit - usedBytes });
      return value ?? null;
    },

    async loadRecord(job) {
      const loaded = { ...job, data: await load(job.data) };
      if (job.progress !== undefined) loaded.progress = await load(job.progress);
      if (loaded.state === 'completed') loaded.result = await load(loaded.result);
      return loaded;
    },
  };
}

export function jsonBytes(value: unknown): number {
  return Buffer.byteLength(JSON.stringify(value) ?? '');
}

function isPointer(value: unknown): value is Pointer {
  return (
    typeof value === 'object' &&
    value !== null &&
    '$kiq' in value &&
    typeof value.$kiq === 'string' &&
    Object.keys(value).length === 1
  );
}

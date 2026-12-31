import { decodeJob, parseJson, readObject } from '../../codec.js';
import type { JobChange, JobRecord } from '../../types.js';

const NUMBERS = ['runAt', 'attemptsMade', 'stalledCount', 'startedAt', 'finishedAt'] as const;
const CHANGES = ['data', 'progress'] as const;

/** Checks the reply of HGETALL on a job hash. */
export function decodeHash(reply: unknown): JobRecord {
  const hash = toMap(readList(reply));
  const change = CHANGES.filter((key) => hash.has(key)).map((key) => [key, parseJson(hash.get(key))]);
  const numbers = NUMBERS.map((key) => [key, hash.has(key) ? Number(hash.get(key)) : undefined]);
  return decodeJob({
    ...readObject(parseJson(hash.get('job')), 'job'),
    ...Object.fromEntries([...numbers, ...change]),
    state: hash.get('state'),
    error: hash.get('error'),
    result: hash.has('result') ? parseJson(hash.get('result')) : undefined,
  });
}

/** The field of the job hash that holds a change, and its value. New data wins over the data in `job`. */
export function encodeChange(change: JobChange): [field: string, value: string] {
  return 'data' in change
    ? ['data', JSON.stringify(change.data)]
    : ['progress', JSON.stringify(change.progress)];
}

export function readList(reply: unknown): unknown[] {
  if (!Array.isArray(reply)) throw new TypeError('Redis did not reply with a list');
  return reply;
}

export function toMap(flat: unknown[]): Map<unknown, unknown> {
  const map = new Map<unknown, unknown>();
  for (let i = 0; i < flat.length; i += 2) map.set(flat[i], flat[i + 1]);
  return map;
}

import { randomUUID } from 'node:crypto';
import { decodeJob, parseJson, readNumber, readObject } from '../../codec.js';
import type { JobRecord, NewJob } from '../../types.js';
import { dueKey, jobKey, nextInsertionKey, pendingKey, stateKey } from './keys.js';

export function newItem(job: NewJob): Record<string, unknown> & { version: string } {
  const { queue, runAt, createdAt, opts } = job;
  const state = runAt > Date.now() ? 'delayed' : 'waiting';
  const insertionKey = nextInsertionKey(createdAt);
  return {
    ...job,
    data: JSON.stringify(job.data),
    state,
    attemptsMade: 0,
    stalledCount: 0,
    version: randomUUID(),
    pk: jobKey(job),
    gsi1pk: pendingKey({ queue, priority: opts.priority }),
    gsi1sk: dueKey({ runAt, insertionKey }),
    gsi3pk: stateKey({ queue, state }),
    gsi3sk: insertionKey,
  };
}

export function decodeItem(raw: unknown): JobRecord {
  const item = readObject(raw, 'item');
  const result = item['result'] === undefined ? undefined : parseJson(item['result']);
  return decodeJob({ ...item, data: parseJson(item['data']), result });
}

export function isExpired(raw: unknown): boolean {
  const item = readObject(raw, 'item');
  return item['expiresAtMs'] !== undefined && readNumber(item, 'expiresAtMs') <= Date.now();
}

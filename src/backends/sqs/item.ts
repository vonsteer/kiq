import type { PutCommandInput } from '@aws-sdk/lib-dynamodb';
import { refKey } from '../../children.js';
import { decodeJob, parseJson, readNumber, readObject } from '../../codec.js';
import { jsonBytes } from '../../payload.js';
import { expiryOf, keepCountOf } from '../../retention.js';
import type { JobRecord, JobRef, NewJob } from '../../types.js';
import { ttlAttribute } from './table.js';
import type { Key } from './update.js';

export const MAX_PAYLOAD_BYTES = 350_000;
const MAX_ERROR_LENGTH = 10_000;
let sequence = 0;

export function jobKey({ queue, id }: JobRef): Key {
  return { pk: `job#${queue}`, sk: id };
}

function newItem({ job, version }: { job: NewJob; version: string }): Record<string, unknown> {
  return {
    ...job,
    ...jobKey(job),
    data: JSON.stringify(job.data),
    state: job.runAt > Date.now() ? 'delayed' : 'waiting',
    attemptsMade: 0,
    stalledCount: 0,
    version,
    position: nextPosition(job.createdAt),
    ...(job.children && {
      waitsFor: new Set(job.children.map(refKey)),
      childResults: {},
      roomBytes: MAX_PAYLOAD_BYTES - jsonBytes([job.data, job.children, job.children]),
    }),
  };
}

/** Writes the row of a new job, unless a job that didn't expire has its id. */
export function addInput(args: { table: string; job: NewJob; version: string }): PutCommandInput {
  const { table, job, version } = args;
  return {
    TableName: table,
    Item: newItem({ job, version }),
    ConditionExpression: 'attribute_not_exists(pk) OR expiresAtMs <= :now OR version = :version',
    ExpressionAttributeValues: { ':now': Date.now(), ':version': version },
  };
}

/** The row of a failed job from a queue that isn't tracked. */
export function failedItem({ job, error }: { job: JobRecord; error: string }): Record<string, unknown> {
  return {
    ...job,
    ...jobKey(job),
    ...finishedFields({ job, outcome: { state: 'failed', error } }),
    data: JSON.stringify(job.data),
    progress: JSON.stringify(job.progress),
    position: nextPosition(job.createdAt),
  };
}

export function finishedFields(args: {
  job: Pick<NewJob, 'queue' | 'opts'>;
  outcome: { state: 'completed'; result: string } | { state: 'failed'; error: string };
}): Record<string, unknown> & { expiresAtMs: number; finishedAt: number } {
  const { job, outcome } = args;
  const { opts, queue } = job;
  const { state } = outcome;
  const finishedAt = Date.now();
  const expiry = expiryOf({ opts, state, finishedAt });
  const expiresAtMs = Math.min(expiry, Number.MAX_SAFE_INTEGER);
  const stored = outcome.state === 'failed' ? { ...outcome, error: shorten(outcome.error) } : outcome;
  const kept = keepCountOf({ opts, state }) === undefined ? {} : { keptIn: keptIn({ queue, state }) };
  return { ...stored, ...kept, finishedAt, expiresAtMs, [ttlAttribute]: Math.ceil(expiresAtMs / 1_000) };
}

/** Groups the finished jobs that are counted together. */
export function keptIn({ queue, state }: { queue: string; state: 'completed' | 'failed' }): string {
  return `${state}#${queue}`;
}

export function shorten(error: string): string {
  return error.slice(0, MAX_ERROR_LENGTH);
}

export function decodeItem(raw: unknown): JobRecord {
  const item = readObject(raw, 'item');
  const read = (name: string): unknown => (item[name] === undefined ? undefined : parseJson(item[name]));
  return decodeJob({
    ...item,
    data: parseJson(item['data']),
    progress: read('progress'),
    result: read('result'),
  });
}

export function isExpired(raw: unknown): boolean {
  const item = readObject(raw, 'item');
  return item['expiresAtMs'] !== undefined && readNumber(item, 'expiresAtMs') <= Date.now();
}

function nextPosition(createdAt: number): string {
  sequence += 1;
  return [createdAt, sequence].map((value) => String(value).padStart(16, '0')).join('#');
}

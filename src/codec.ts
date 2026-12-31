import { KiqCorruptJobError } from './errors.js';
import type {
  Backoff,
  ChildRef,
  CustomBackoff,
  Deduplication,
  JobEvent,
  JobOptions,
  JobProgress,
  JobRecord,
  JobRef,
  JobStatus,
  NewJob,
} from './types.js';

type Fields = Record<string, unknown>;

const NUMERIC_OPTIONS = [
  'delay',
  'attempts',
  'priority',
  'timeoutMs',
  'keepCompletedMs',
  'keepFailedMs',
  'keepCompletedCount',
  'keepFailedCount',
] as const;

/** Checks a stored job. `null` and missing fields mean the same thing. */
export function decodeJob(raw: unknown): JobRecord {
  const fields = readObject(raw, 'job');
  return { ...decodeNewJob(fields), ...decodeProgress(fields), ...decodeStatus(fields) };
}

/** Runs a decoder, and returns nothing for a corrupt job, so one can't hide the others in a list. */
export function skipCorrupt(decode: () => JobRecord): JobRecord[] {
  try {
    return [decode()];
  } catch (error) {
    if (error instanceof KiqCorruptJobError) return [];
    throw error;
  }
}

export function decodeEvent(message: string): JobEvent {
  const fields = readObject(parseJson(message), 'event');
  const type = readString(fields, 'type');
  const job = {
    id: readString(fields, 'id'),
    queue: readString(fields, 'queue'),
    name: readString(fields, 'name'),
  };
  switch (type) {
    case 'active':
    case 'completed':
    case 'stalled':
    case 'progress':
      return { type, ...job };
    case 'failed':
    case 'retrying':
      return { type, ...job, error: readString(fields, 'error') };
    default:
      throw new KiqCorruptJobError(`unknown event ${type}`);
  }
}

export function parseJson(text: unknown): unknown {
  if (typeof text !== 'string') throw new KiqCorruptJobError('stored JSON is not a string');
  try {
    return JSON.parse(text);
  } catch {
    throw new KiqCorruptJobError('stored JSON does not parse');
  }
}

/** The type comes from the task that wrote the value, which kiq can't check at run time. */
export function trustTaskType<T>(value: unknown): T {
  return value as T;
}

export function readObject(value: unknown, what: string): Fields {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new KiqCorruptJobError(`${what} is not an object`);
  }
  return value as Fields;
}

export function readString(fields: Fields, key: string): string {
  const value = fields[key];
  if (typeof value !== 'string') throw new KiqCorruptJobError(`${key} is not a string`);
  return value;
}

export function readNumber(fields: Fields, key: string): number {
  const value = fields[key];
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new KiqCorruptJobError(`${key} is not a number`);
  }
  return value;
}

function isMissing(fields: Fields, key: string): boolean {
  return fields[key] === undefined || fields[key] === null;
}

function decodeNewJob(fields: Fields): NewJob {
  if (fields['data'] === undefined) throw new KiqCorruptJobError('data is missing');
  return {
    id: readString(fields, 'id'),
    queue: readString(fields, 'queue'),
    name: readString(fields, 'name'),
    data: fields['data'],
    meta: decodeMeta(fields['meta']),
    opts: decodeOptions(fields['opts']),
    runAt: readNumber(fields, 'runAt'),
    createdAt: readNumber(fields, 'createdAt'),
    ...(isMissing(fields, 'parent') ? {} : { parent: decodeRef(fields['parent']) }),
    ...(isMissing(fields, 'children') ? {} : { children: decodeChildren(fields['children']) }),
  };
}

function decodeRef(value: unknown): JobRef {
  const fields = readObject(value, 'parent');
  return { queue: readString(fields, 'queue'), id: readString(fields, 'id') };
}

function decodeChildren(value: unknown): ChildRef[] {
  if (!Array.isArray(value)) throw new KiqCorruptJobError('children is not a list');
  return value.map((child) => ({ ...decodeRef(child), name: readString(child, 'name') }));
}

function decodeProgress(fields: Fields): JobProgress {
  const progress: JobProgress = {
    attemptsMade: readNumber(fields, 'attemptsMade'),
    stalledCount: readNumber(fields, 'stalledCount'),
  };
  if (!isMissing(fields, 'startedAt')) progress.startedAt = readNumber(fields, 'startedAt');
  if (!isMissing(fields, 'progress')) progress.progress = fields['progress'];
  return progress;
}

function decodeStatus(fields: Fields): JobStatus {
  const state = readString(fields, 'state');
  const lastError = isMissing(fields, 'error') ? {} : { lastError: readString(fields, 'error') };
  switch (state) {
    case 'waiting':
    case 'delayed':
    case 'active':
      return { state, ...lastError };
    case 'completed':
      return {
        state,
        finishedAt: readNumber(fields, 'finishedAt'),
        result: fields['result'] ?? null,
        ...lastError,
      };
    case 'failed':
      return { state, finishedAt: readNumber(fields, 'finishedAt'), error: readString(fields, 'error') };
    default:
      throw new KiqCorruptJobError(`unknown state ${state}`);
  }
}

function decodeMeta(value: unknown): Record<string, string> {
  const fields = readObject(value, 'meta');
  return Object.fromEntries(Object.keys(fields).map((key) => [key, readString(fields, key)]));
}

function decodeOptions(value: unknown): JobOptions {
  const fields = readObject(value, 'opts');
  const opts: JobOptions = {};
  for (const key of NUMERIC_OPTIONS) {
    if (!isMissing(fields, key)) opts[key] = readNumber(fields, key);
  }
  if (!isMissing(fields, 'jobId')) opts.jobId = readString(fields, 'jobId');
  if (!isMissing(fields, 'backoff')) opts.backoff = decodeBackoff(fields['backoff']);
  if (!isMissing(fields, 'deduplication')) {
    opts.deduplication = decodeDeduplication(fields['deduplication']);
  }
  return opts;
}

export function decodeDeduplication(value: unknown): Deduplication {
  const fields = readObject(value, 'deduplication');
  const ttl = isMissing(fields, 'ttlMs') ? {} : { ttlMs: readNumber(fields, 'ttlMs') };
  return { id: readString(fields, 'id'), ...ttl };
}

function decodeBackoff(value: unknown): Backoff {
  const fields = readObject(value, 'backoff');
  const type = readString(fields, 'type');
  if (type === 'custom') return decodeCustomBackoff(fields);
  if (type !== 'fixed' && type !== 'exponential') throw new KiqCorruptJobError(`unknown backoff ${type}`);
  const jitter = isMissing(fields, 'jitter') ? {} : { jitter: readNumber(fields, 'jitter') };
  return { type, delay: readNumber(fields, 'delay'), ...jitter };
}

function decodeCustomBackoff(fields: Record<string, unknown>): CustomBackoff {
  const backoff: CustomBackoff = { type: 'custom', name: readString(fields, 'name') };
  if (!isMissing(fields, 'delay')) backoff.delay = readNumber(fields, 'delay');
  if (!isMissing(fields, 'options')) backoff.options = fields['options'];
  return backoff;
}

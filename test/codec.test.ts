import { expect, it } from 'vitest';
import { decodeHash } from '../src/backends/redis/decode.js';
import { decodeJob, parseJson, skipCorrupt } from '../src/codec.js';
import { KiqCorruptJobError } from '../src/errors.js';

const stored = {
  id: 'a',
  queue: 'q',
  name: 't',
  data: null,
  meta: {},
  opts: {},
  runAt: 1,
  createdAt: 1,
  attemptsMade: 0,
  stalledCount: 0,
  state: 'waiting',
};

it('reads a job whose optional fields are null or missing', () => {
  expect(decodeJob({ ...stored, startedAt: null, error: null, opts: { attempts: null } })).toEqual(stored);
});

it.each([
  ['job is not an object', []],
  ['data is missing', { ...stored, data: undefined }],
  ['name is not a string', { ...stored, name: 5 }],
  ['runAt is not a number', { ...stored, runAt: 'soon' }],
  ['runAt is not a number', { ...stored, runAt: Number.NaN }],
  ['unknown state lost', { ...stored, state: 'lost' }],
  ['unknown backoff random', { ...stored, opts: { backoff: { type: 'random', delay: 1 } } }],
])('refuses a job when %s', (reason, job) => {
  expect(() => decodeJob(job)).toThrow(KiqCorruptJobError);
  expect(() => decodeJob(job)).toThrow(reason);
});

it.each([[5], ['{']])('refuses %j as stored JSON', (text) => {
  expect(() => parseJson(text)).toThrow(KiqCorruptJobError);
});

it('skips a corrupt job, and only that', () => {
  expect(skipCorrupt(() => decodeJob({}))).toEqual([]);
  const broken = () => {
    throw new TypeError('bug');
  };
  expect(() => skipCorrupt(broken)).toThrow('bug');
});

it('refuses a Redis reply that is not a list', () => {
  expect(() => decodeHash('OK')).toThrow('Redis did not reply with a list');
});

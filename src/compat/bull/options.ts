import type { Backoff, JobOptions as KiqJobOptions } from '../../types.js';
import type { BackoffOptions, JobOptions, QueueOptions } from './types.js';
import { assertKnownKeys, unsupported } from './unsupported.js';

/** Bull runs jobs without a priority after all the others, and kiq runs them first. */
export const NO_PRIORITY = 2_097_152;

const JOB_KEYS = [
  'attempts',
  'backoff',
  'delay',
  'jobId',
  'priority',
  'removeOnComplete',
  'removeOnFail',
  'timeout',
];
const QUEUE_KEYS = ['kiq', 'limiter', 'defaultJobOptions', 'settings', 'prefix'];
const SETTINGS_KEYS = [
  'lockDuration',
  'maxStalledCount',
  'lockRenewTime',
  'stalledInterval',
  'guardInterval',
  'retryProcessDelay',
  'drainDelay',
];

export function assertQueueOptions(options: QueueOptions): void {
  if (!options?.kiq) {
    throw new Error(
      '@vonsteer/kiq/bull does not connect to Redis by itself, pass { kiq: createKiq({ backend }) } as the queue options',
    );
  }
  const { settings = {}, limiter } = options;
  assertKnownKeys({ options, known: QUEUE_KEYS });
  assertKnownKeys({ options: settings, known: SETTINGS_KEYS, prefix: 'settings.' });
  if (!limiter) return;
  assertKnownKeys({ options: limiter, known: ['max', 'duration'], prefix: 'limiter.' });
  if (!limiter.max || !limiter.duration) {
    throw new TypeError('Limiter requires `max` and `duration` options');
  }
}

export function toKiqOptions(opts: Omit<JobOptions, 'repeat'>): KiqJobOptions {
  assertKnownKeys({ options: opts, known: JOB_KEYS });
  const jobId = String(opts.jobId ?? '');
  const converted: KiqJobOptions = {
    attempts: Math.trunc(toNumber('attempts', opts.attempts ?? 1)),
    delay: Math.max(toNumber('delay', opts.delay ?? 0), 0),
    priority: toKiqPriority(opts.priority),
  };
  if (jobId) converted.jobId = jobId;
  if (opts.backoff) converted.backoff = toKiqBackoff(opts.backoff);
  if (opts.timeout) converted.timeoutMs = toNumber('timeout', opts.timeout);
  if (isRemoved('removeOnComplete', opts.removeOnComplete)) converted.keepCompletedMs = 0;
  if (isRemoved('removeOnFail', opts.removeOnFail)) converted.keepFailedMs = 0;
  return converted;
}

export function toBullOptions(opts: KiqJobOptions): JobOptions {
  return {
    attempts: opts.attempts ?? 1,
    delay: opts.delay ?? 0,
    backoff: opts.backoff,
    jobId: opts.jobId,
    priority: opts.priority === NO_PRIORITY ? undefined : opts.priority,
    timeout: opts.timeoutMs,
    removeOnComplete: opts.keepCompletedMs === 0 ? true : undefined,
    removeOnFail: opts.keepFailedMs === 0 ? true : undefined,
  };
}

export function toNumber(name: string, value: unknown): number {
  const number = Number(value);
  if (!Number.isFinite(number)) throw new TypeError(`${name} must be a finite number, got ${value}`);
  return number;
}

function toKiqPriority(value: number | undefined): number {
  const priority = toNumber('priority', value ?? 0);
  if (priority === 0) return NO_PRIORITY;
  if (Number.isInteger(priority) && priority > 0 && priority < NO_PRIORITY) return priority;
  throw unsupported(`priority ${priority} (outside 1 to ${NO_PRIORITY - 1})`);
}

function toKiqBackoff(backoff: number | BackoffOptions): Backoff {
  if (typeof backoff !== 'object') return { type: 'fixed', delay: toNumber('backoff', backoff) };
  assertKnownKeys({ options: backoff, known: ['type', 'delay'], prefix: 'backoff.' });
  const { type, delay = 0 } = backoff;
  if (type !== 'fixed' && type !== 'exponential') throw unsupported(`backoff.type ${type}`);
  return { type, delay: toNumber('backoff.delay', delay) };
}

function isRemoved(name: string, value: unknown): boolean {
  if (value === true) return true;
  if (value === undefined || value === false) return false;
  throw unsupported(`${name} with a number or an object`);
}

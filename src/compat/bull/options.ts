import type { BackendCapabilities, Backoff, JobOptions as KiqJobOptions } from '../../types.js';
import { fromKiqBackoff, isBuiltIn, toCustomBackoff } from '../custom-backoff.js';
import { KEEP_KEYS, type RemoveOption, toKeepOptions, toRemoveOption } from '../keep-jobs.js';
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
  'backoffStrategies',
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

export function toKiqOptions(
  opts: Omit<JobOptions, 'repeat'>,
  capabilities: BackendCapabilities,
): KiqJobOptions {
  const { removeOnComplete, removeOnFail } = opts;
  assertKnownKeys({ options: opts, known: JOB_KEYS });
  assertKeepKeys('removeOnComplete', removeOnComplete);
  assertKeepKeys('removeOnFail', removeOnFail);
  const jobId = String(opts.jobId ?? '');
  const converted: KiqJobOptions = {
    attempts: Math.trunc(toNumber('attempts', opts.attempts ?? 1)),
    delay: Math.max(toNumber('delay', opts.delay ?? 0), 0),
    priority: toKiqPriority(opts.priority),
    ...toKeepOptions({ removeOnComplete, removeOnFail, capabilities }),
  };
  if (jobId) converted.jobId = jobId;
  if (opts.backoff) converted.backoff = toKiqBackoff(opts.backoff);
  if (opts.timeout) converted.timeoutMs = toNumber('timeout', opts.timeout);
  return converted;
}

export function toBullOptions(opts: KiqJobOptions): JobOptions {
  return {
    attempts: opts.attempts ?? 1,
    delay: opts.delay ?? 0,
    backoff: opts.backoff && fromKiqBackoff(opts.backoff),
    jobId: opts.jobId,
    priority: opts.priority === NO_PRIORITY ? undefined : opts.priority,
    timeout: opts.timeoutMs,
    removeOnComplete: toRemoveOption({ ms: opts.keepCompletedMs, count: opts.keepCompletedCount }),
    removeOnFail: toRemoveOption({ ms: opts.keepFailedMs, count: opts.keepFailedCount }),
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
  const { type, options } = backoff;
  const delay = toNumber('backoff.delay', backoff.delay ?? 0);
  if (!type || typeof type !== 'string') throw unsupported(`backoff.type ${type}`);
  const known = isBuiltIn(type) ? ['type', 'delay'] : ['type', 'delay', 'options'];
  assertKnownKeys({ options: backoff, known, prefix: 'backoff.' });
  return isBuiltIn(type) ? { type, delay } : toCustomBackoff({ type, delay, options });
}

function assertKeepKeys(name: string, keep: RemoveOption | undefined): void {
  if (typeof keep === 'object') assertKnownKeys({ options: keep, known: KEEP_KEYS, prefix: `${name}.` });
}

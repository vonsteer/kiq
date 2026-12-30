import { KiqUnsupportedError } from '../../errors.js';

const QUEUE_METHODS = [
  'base64Name',
  'clean',
  'clientName',
  'disconnect',
  'empty',
  'getCountsPerPriority',
  'getJobLogs',
  'getMetrics',
  'getNextJob',
  'getRepeatableCount',
  'getRepeatableJobs',
  'getStalledCount',
  'getWorkers',
  'multi',
  'nextRepeatableJob',
  'obliterate',
  'parseClientList',
  'pause',
  'removeDebounceKey',
  'removeJobs',
  'removeRepeatableByKey',
  'resume',
  'retryJob',
  'retryJobs',
  'setWorkerName',
  'toKey',
  'whenCurrentJobsFinished',
] as const;

const JOB_METHODS = [
  'discard',
  'extendLock',
  'isDiscarded',
  'lockKey',
  'log',
  'moveToCompleted',
  'moveToDelayed',
  'moveToFailed',
  'progress',
  'promote',
  'releaseLock',
  'retry',
  'takeLock',
  'update',
] as const;

const EVENTS: readonly unknown[] = [
  'cleaned',
  'debounced',
  'delayed',
  'drained',
  'duplicated',
  'lock-extension-failed',
  'paused',
  'progress',
  'removed',
  'resumed',
];

type Unsupported<Name extends string> = Record<Name, (...args: unknown[]) => never>;

export type UnsupportedQueueMethods = Unsupported<(typeof QUEUE_METHODS)[number]>;
export type UnsupportedJobMethods = Unsupported<(typeof JOB_METHODS)[number]>;

export function unsupported(option: string): KiqUnsupportedError {
  return new KiqUnsupportedError({ option, by: '@vonsteer/kiq/bull' });
}

export function addUnsupportedQueueMethods(prototype: object): void {
  for (const name of QUEUE_METHODS) defineThrowing({ prototype, name, option: name });
}

export function addUnsupportedJobMethods(prototype: object): void {
  for (const name of JOB_METHODS) defineThrowing({ prototype, name, option: `job.${name}` });
}

export function assertSupportedEvent(event: string | symbol): void {
  if (EVENTS.includes(event) || String(event).startsWith('global:')) {
    throw unsupported(`on('${String(event)}')`);
  }
}

/** An `undefined` option counts as not given. */
export function assertKnownKeys(args: { options: object; known: readonly string[]; prefix?: string }): void {
  const { options, known, prefix = '' } = args;
  for (const [key, value] of Object.entries(options)) {
    if (value !== undefined && !known.includes(key)) throw unsupported(`${prefix}${key}`);
  }
}

function defineThrowing(args: { prototype: object; name: string; option: string }): void {
  const value = (): never => {
    throw unsupported(args.option);
  };
  Object.defineProperty(args.prototype, args.name, { value, configurable: true, writable: true });
}

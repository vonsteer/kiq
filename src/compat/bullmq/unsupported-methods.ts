export const JOB_METHODS = [
  'addJob',
  'asJSON',
  'asJSONSandbox',
  'changeDelay',
  'changePriority',
  'clearLogs',
  'extendLock',
  'getDependenciesCount',
  'getFailedChildrenValues',
  'getIgnoredChildrenFailures',
  'log',
  'moveToCompleted',
  'moveToDelayed',
  'moveToFailed',
  'moveToWait',
  'moveToWaitingChildren',
  'removeChildDependency',
  'removeDeduplicationKey',
  'removeUnprocessedChildren',
  'toFlowEntry',
  'waitUntilFinished',
] as const;

export const JOB_STATICS = ['addJobLog', 'create', 'createBulk', 'fromJSON', 'optsFromJSON'] as const;

export const QUEUE_METHODS = [
  'addJobLog',
  'clean',
  'disconnect',
  'drain',
  'exportPrometheusMetrics',
  'getBackend',
  'getCountsPerPriority',
  'getDebounceJobId',
  'getDeduplicationJobId',
  'getDependencies',
  'getGlobalConcurrency',
  'getGlobalRateLimit',
  'getJobLogs',
  'getJobScheduler',
  'getJobSchedulers',
  'getJobSchedulersCount',
  'getMeta',
  'getMetrics',
  'getQueueEvents',
  'getRanges',
  'getRateLimitTtl',
  'getVersion',
  'getWaitingChildrenCount',
  'getWorkers',
  'getWorkersCount',
  'isMaxed',
  'obliterate',
  'rateLimit',
  'recordJobCountsMetric',
  'removeDebounceKey',
  'removeDeduplicationKey',
  'removeDeprecatedPriorityKey',
  'removeGlobalConcurrency',
  'removeGlobalRateLimit',
  'removeOrphanedJobs',
  'removeRateLimitKey',
  'setGlobalConcurrency',
  'setGlobalRateLimit',
  'trace',
  'trimEvents',
  'updateJobProgress',
] as const;

export const WORKER_METHODS = [
  'cancelAllJobs',
  'cancelJob',
  'delay',
  'disconnect',
  'extendJobLocks',
  'getBackend',
  'getNextJob',
  'processJob',
  'rateLimit',
  'startStalledCheckTimer',
  'trace',
] as const;

export const WORKER_STATICS = ['RateLimitError'] as const;

export const QUEUE_EVENTS_METHODS = ['disconnect', 'getBackend', 'run', 'trace'] as const;

export const FLOW_PRODUCER_METHODS = ['disconnect', 'getBackend', 'getFlow'] as const;

export type JobMethod = (typeof JOB_METHODS)[number];
export type JobStatic = (typeof JOB_STATICS)[number];
export type QueueMethod = (typeof QUEUE_METHODS)[number];
export type WorkerMethod = (typeof WORKER_METHODS)[number];
export type WorkerStatic = (typeof WORKER_STATICS)[number];
export type QueueEventsMethod = (typeof QUEUE_EVENTS_METHODS)[number];
export type FlowProducerMethod = (typeof FLOW_PRODUCER_METHODS)[number];

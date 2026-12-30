const RESERVED: readonly string[] = [
  'active',
  'wait',
  'waiting-children',
  'paused',
  'id',
  'delayed',
  'prioritized',
  'stalled-check',
  'completed',
  'failed',
  'stalled',
  'repeat',
  'limiter',
  'meta',
  'events',
  'pc',
  'marker',
  'priority',
];

/** Refuses the custom ids that BullMQ refuses, with its messages. */
export function checkedJobId(jobId: string): string {
  if (`${Number.parseInt(jobId, 10)}` === jobId) throw new Error('Custom Id cannot be integers');
  if (![1, 3].includes(jobId.split(':').length)) throw new Error('Custom Id cannot contain :');
  if (isReserved(jobId)) throw new Error(`Custom Id cannot be a reserved name: ${jobId}`);
  return jobId;
}

function isReserved(jobId: string): boolean {
  if (jobId.startsWith('repeat:')) return !/^repeat:[^:]*:\d{13}$/.test(jobId);
  return RESERVED.includes(jobId) || /^(metrics|de|dn):/.test(jobId);
}

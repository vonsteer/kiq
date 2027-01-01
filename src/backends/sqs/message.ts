import { createHash } from 'node:crypto';
import { decodeJob, parseJson, readNumber, readObject, readString } from '../../codec.js';
import type { JobRecord, JobRef, NewJob } from '../../types.js';
import { shorten } from './item.js';

/** Tells one failure of a job from its later ones, because each new run of a job changes its `runAt`. */
export type Failure = Pick<NewJob, 'runAt' | 'createdAt'>;

/** What SQS carries: the whole job, or only the version of its row if the queue is tracked. */
export type Message = JobRef & {
  runAt: number;
  priority: number;
  /** SQS drops a second message with the same key for 5 minutes. */
  dedupeKey: string;
} & ({ kind: 'light'; job: JobRecord } | { kind: 'tracked'; version: string; failure?: Failure });

export function addressOf({ queue, id, opts }: NewJob): Pick<Message, 'queue' | 'id' | 'priority'> {
  return { queue, id, priority: opts.priority ?? 0 };
}

export function encodeMessage(message: Message): string {
  if (message.kind === 'tracked') return JSON.stringify(message);
  const { job, ...address } = message;
  const { startedAt: _, ...stored } = job;
  return JSON.stringify({
    ...address,
    job: { ...stored, error: 'lastError' in job ? job.lastError : undefined },
  });
}

/** A crashed worker and the one after it make the same key for the same failure. */
export function failureKey({ queue, id, runAt }: JobRecord): string {
  return hashOf({ queue, id: JSON.stringify([id, runAt]) });
}

/** A failed job, as the message that runs it from the start once it is back in the queue of its workers. */
export function encodeDeadLetter(args: { job: JobRecord; error: string; kind: Message['kind'] }): string {
  const { job, error, kind } = args;
  const { runAt, createdAt } = job;
  const finishedAt = Date.now();
  const key = failureKey(job);
  const fresh = { state: 'waiting', runAt: finishedAt, attemptsMade: 0, stalledCount: 0 };
  return JSON.stringify({
    ...{ ...addressOf(job), kind, runAt: finishedAt, dedupeKey: key },
    ...{ version: key, failure: { runAt, createdAt }, error: shorten(error), finishedAt },
    job: { ...job, ...fresh, lastError: undefined },
  });
}

export function decodeMessage(body: unknown): Message {
  const fields = readObject(parseJson(body), 'message');
  const address = {
    queue: readString(fields, 'queue'),
    id: readString(fields, 'id'),
    runAt: readNumber(fields, 'runAt'),
    priority: readNumber(fields, 'priority'),
    dedupeKey: readString(fields, 'dedupeKey'),
  };
  if (fields['kind'] === 'tracked') {
    const failure = fields['failure'] === undefined ? {} : { failure: decodeFailure(fields['failure']) };
    return { ...address, kind: 'tracked', version: readString(fields, 'version'), ...failure };
  }
  const job = decodeJob({ ...readObject(fields['job'], 'job'), state: 'waiting' });
  return { ...address, kind: 'light', job };
}

function decodeFailure(value: unknown): Failure {
  const fields = readObject(value, 'failure');
  return { runAt: readNumber(fields, 'runAt'), createdAt: readNumber(fields, 'createdAt') };
}

/**
 * SQS holds back the group of a message that is hidden or runs. The version of a row already keeps a job
 * from running twice, so only messages without a row share the group of their job.
 */
export function groupOf(message: Message): string {
  return message.kind === 'tracked' ? message.version : hashOf(message);
}

/** Within the limits SQS sets for group and deduplication ids, whatever the names look like. */
export function hashOf({ queue, id }: JobRef): string {
  return createHash('sha256')
    .update(JSON.stringify([queue, id]))
    .digest('hex');
}

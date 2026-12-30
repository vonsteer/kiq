import { createHash } from 'node:crypto';
import { decodeJob, parseJson, readNumber, readObject, readString } from '../../codec.js';
import type { JobRecord, JobRef, NewJob } from '../../types.js';

/** What SQS carries: the whole job, or only the version of its row if the queue is tracked. */
export type Message = JobRef & {
  runAt: number;
  priority: number;
  /** SQS drops a second message with the same key for 5 minutes. */
  dedupeKey: string;
} & ({ kind: 'light'; job: JobRecord } | { kind: 'tracked'; version: string });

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
    return { ...address, kind: 'tracked', version: readString(fields, 'version') };
  }
  const job = decodeJob({ ...readObject(fields['job'], 'job'), state: 'waiting' });
  return { ...address, kind: 'light', job };
}

/** Within the limits SQS sets for group and deduplication ids, whatever the names look like. */
export function hashOf({ queue, id }: JobRef): string {
  return createHash('sha256')
    .update(JSON.stringify([queue, id]))
    .digest('hex');
}

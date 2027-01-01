import { AFTER_CHILDREN } from '../../children.js';
import { readObject, readString } from '../../codec.js';
import type { JobRecord, JobRef } from '../../types.js';
import { decodeItem, isExpired, jobKey } from './item.js';
import type { Failure } from './message.js';
import { ttlAttribute } from './table.js';
import type { Change } from './update.js';

const FINISHED_ATTRIBUTES = ['finishedAt', 'error', 'expiresAtMs', 'keptIn', ttlAttribute];

/** Makes a job due under a new version. Returns the job and the version that its message needs. */
export type RunNow = (
  args: JobRef & { version: string; afterChildren?: boolean },
) => Promise<{ job: JobRecord; version: string } | null>;

/** Makes a redriven job due, if its row still holds the same failure. */
export type Redrive = (args: JobRef & { version: string; failure: Failure }) => Promise<JobRecord | null>;

export function createRedrive(apply: (change: Change) => Promise<unknown>): Redrive {
  return async ({ version, failure, ...ref }) => {
    const expected = { state: 'failed', ...failure };
    const changed = await apply({ key: jobKey(ref), expected, ...startOver(version) });
    return changed === undefined ? null : decodeItem(changed);
  };
}

export function createRunNow(args: {
  read(ref: JobRef): Promise<unknown>;
  apply(change: Change): Promise<unknown>;
}): RunNow {
  const { read, apply } = args;

  return async ({ version, afterChildren = false, ...ref }) => {
    const row = await read(ref);
    if (row === undefined || isExpired(row)) return null;
    const job = decodeItem(row);
    const fields = readObject(row, 'item');
    const step = nextStep({ job, afterChildren, isPending: fields['waitsFor'] !== undefined });
    if (step === 'nothing') return null;
    if (step === 'send again') return { job, version: readString(fields, 'version') };
    const changed = await apply(release({ job, version }));
    return changed === undefined ? null : { job: decodeItem(changed), version };
  };
}

function release({ job, version }: { job: JobRecord; version: string }): Change {
  const { state } = job;
  const change = { key: jobKey(job), expected: { state } };
  if (state === 'failed') return { ...change, ...startOver(version) };
  return { ...change, set: { state: 'waiting', version, runAt: Date.now() } };
}

function startOver(version: string): Pick<Change, 'set' | 'remove'> {
  const set = { state: 'waiting', version, runAt: Date.now(), attemptsMade: 0, stalledCount: 0 };
  return { set, remove: FINISHED_ATTRIBUTES };
}

/** A parent that its children released can have lost its message, so a repeated release sends it again. */
function nextStep(args: {
  job: JobRecord;
  afterChildren: boolean;
  isPending: boolean;
}): 'release' | 'send again' | 'nothing' {
  const { job, afterChildren, isPending } = args;
  if (job.state === 'active' || job.state === 'completed') return 'nothing';
  if (job.runAt === AFTER_CHILDREN) return isPending ? 'nothing' : 'release';
  if (!afterChildren) return 'release';
  return job.state === 'waiting' ? 'send again' : 'nothing';
}

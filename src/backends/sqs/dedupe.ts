import {
  DeleteCommand,
  type DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
  type PutCommandInput,
  TransactWriteCommand,
} from '@aws-sdk/lib-dynamodb';
import { readNumber, readObject, readString } from '../../codec.js';
import { sleep } from '../../timers.js';
import type { AddResult, JobRef, NewJob } from '../../types.js';
import { addInput, jobKey } from './item.js';
import { ttlAttribute } from './table.js';
import { type Key, unlessRejected } from './update.js';

const WAITS_MS = [0, 10, 40, 100, 200, 400];
const TEMPORARY = [
  'ConditionalCheckFailed',
  'ProvisionedThroughputExceeded',
  'ThrottlingError',
  'TransactionConflict',
];

interface Holder {
  jobId: string;
  createdAt: number;
}

/** What a look at the row of a deduplication id found. `free` is the job that held it before. */
export type DedupeLook = { heldBy: string } | { free: Holder | undefined };

/** One row per deduplication id. An id counts as free once its job finished or is gone. */
export interface DedupeRows {
  look(job: NewJob): Promise<DedupeLook>;
  /** Writes the row of the job and the row of its deduplication id, both or none. */
  add(args: { job: NewJob; version: string; seen: DedupeLook; waits?: number[] }): Promise<AddResult>;
  /** Frees the id of a job that is gone, also before its `ttlMs` is over. */
  release(job: NewJob): Promise<void>;
  /** Never rejects, because the job already finished. */
  finished(job: NewJob): Promise<void>;
  /** Lets a job that runs again hold its id, if nobody else does. */
  runsAgain(job: NewJob): Promise<void>;
}

export function createDedupeRows(args: { dynamo: DynamoDBDocumentClient; table: string }): DedupeRows {
  const { dynamo, table: TableName } = args;

  async function read(input: { Key: Key; ProjectionExpression: string }): Promise<unknown> {
    return (await dynamo.send(new GetCommand({ TableName, ConsistentRead: true, ...input }))).Item;
  }

  async function isUnfinished({ queue, jobId, createdAt }: Holder & Pick<JobRef, 'queue'>): Promise<boolean> {
    const Key = jobKey({ queue, id: jobId });
    const row = await read({ Key, ProjectionExpression: 'createdAt, finishedAt' });
    if (row === undefined) return false;
    const { createdAt: current, finishedAt } = readObject(row, 'item');
    return current === createdAt && finishedAt === undefined;
  }

  async function look(job: NewJob): Promise<DedupeLook> {
    if (!job.opts.deduplication) return { free: undefined };
    const row = await read({ Key: keyOf(job), ProjectionExpression: 'jobId, createdAt, endsAtMs' });
    if (row === undefined) return { free: undefined };
    const fields = readObject(row, 'deduplication');
    const holder = { jobId: readString(fields, 'jobId'), createdAt: readNumber(fields, 'createdAt') };
    const isHeld =
      fields['endsAtMs'] === undefined
        ? await isUnfinished({ ...holder, queue: job.queue })
        : readNumber(fields, 'endsAtMs') > Date.now();
    return isHeld ? { heldBy: holder.jobId } : { free: holder };
  }

  function holdInput(job: NewJob, free: Holder = { jobId: '', createdAt: 0 }): PutCommandInput {
    const { id: jobId, createdAt } = job;
    return {
      TableName,
      Item: { ...keyOf(job), jobId, createdAt, ...endOf(job) },
      ConditionExpression: 'attribute_not_exists(pk) OR (jobId = :jobId AND createdAt = :createdAt)',
      ExpressionAttributeValues: { ':jobId': free.jobId, ':createdAt': free.createdAt },
    };
  }

  async function add(args: Parameters<DedupeRows['add']>[0]): Promise<AddResult> {
    const { job, version, seen, waits = WAITS_MS } = args;
    if ('heldBy' in seen) return { id: seen.heldBy, created: false };
    const rows = [{ Put: addInput({ table: TableName, job, version }) }, { Put: holdInput(job, seen.free) }];
    try {
      await dynamo.send(new TransactWriteCommand({ TransactItems: rows }));
      return { id: job.id, created: true };
    } catch (error) {
      if (whyCancelled(error) === 'job exists') return { id: job.id, created: false };
      const [ms, ...later] = waits;
      if (ms === undefined) throw error;
      await sleep(ms);
      return add({ job, version, seen: await look(job), waits: later });
    }
  }

  async function release(job: NewJob): Promise<void> {
    if (!job.opts.deduplication) return;
    const command = new DeleteCommand({
      TableName,
      Key: keyOf(job),
      ConditionExpression: 'jobId = :jobId AND createdAt = :createdAt',
      ExpressionAttributeValues: { ':jobId': job.id, ':createdAt': job.createdAt },
    });
    await unlessRejected(() => dynamo.send(command));
  }

  return {
    look,
    add,
    release,

    async finished(job) {
      if (job.opts.deduplication?.ttlMs === undefined) await release(job).catch(() => {});
    },

    async runsAgain(job) {
      const { deduplication } = job.opts;
      if (!deduplication || deduplication.ttlMs !== undefined) return;
      await unlessRejected(() => dynamo.send(new PutCommand(holdInput(job))));
    },
  };
}

function keyOf({ queue, opts }: NewJob): Key {
  return { pk: `dedupe#${queue}`, sk: String(opts.deduplication?.id) };
}

function endOf({ opts }: NewJob): Record<string, number> {
  const ttlMs = opts.deduplication?.ttlMs;
  if (ttlMs === undefined) return {};
  const endsAtMs = Date.now() + ttlMs;
  return { endsAtMs, [ttlAttribute]: Math.ceil(endsAtMs / 1_000) };
}

/** Why DynamoDB cancelled the transaction of `add`. Throws an error that a second try can't solve. */
function whyCancelled(error: unknown): 'job exists' | 'try again' {
  const reasons = readObject(error, 'error')['CancellationReasons'];
  const codes = Array.isArray(reasons)
    ? reasons.map((reason) => String(readObject(reason, 'reason')['Code']))
    : [];
  if (codes[0] === 'ConditionalCheckFailed') return 'job exists';
  if (codes.some((code) => TEMPORARY.includes(code))) return 'try again';
  throw error;
}

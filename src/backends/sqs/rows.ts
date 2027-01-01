import { randomUUID } from 'node:crypto';
import type { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  DeleteCommand,
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
  paginateQuery,
  UpdateCommand,
} from '@aws-sdk/lib-dynamodb';
import { readNumber, readObject, skipCorrupt } from '../../codec.js';
import type {
  Backend,
  ChildStore,
  JobChange,
  JobRecord,
  JobRef,
  JobState,
  Lease,
  NewJob,
} from '../../types.js';
import { createChildRows } from './children.js';
import { createDedupeRows, type DedupeRows } from './dedupe.js';
import { addInput, decodeItem, failedItem, finishedFields, isExpired, jobKey, shorten } from './item.js';
import type { Retry } from './mode.js';
import { createKeepNewest } from './newest.js';
import { createPauseRow } from './pauses.js';
import { takeRateLimit } from './rate-limit.js';
import { createRedrive, createRunNow, type Redrive, type RunNow } from './run-now.js';
import { type Change, unlessRejected, updateInput } from './update.js';

type RowMethod = 'get' | 'list' | 'counts' | 'remove' | 'rateLimit' | 'setPaused' | 'pausedQueues';

/** `missing` can also mean that `add` has not written the row yet. */
export type RowClaim = Lease | 'missing' | 'outdated' | { dueAt: number };

/** One row per job. The version of a row names the only message that may run the job. */
export interface Rows extends Pick<Backend, RowMethod> {
  readonly dedupe: DedupeRows;
  readonly children: ChildStore;
  readonly runNow: RunNow;
  readonly redrive: Redrive;
  add(args: { job: NewJob; version: string }): Promise<boolean>;
  claim(args: JobRef & { version: string }): Promise<RowClaim>;
  requeue(args: { lease: Lease; retry?: Retry | undefined }): Promise<boolean>;
  update(args: { lease: Lease; change: JobChange }): Promise<boolean>;
  complete(args: { lease: Lease; result: unknown }): Promise<boolean>;
  fail(args: { lease: Lease; error: string }): Promise<boolean>;
  addFailed(args: { job: JobRecord; error: string }): Promise<void>;
  removeFailed(ref: JobRef): Promise<boolean>;
}

const STATES: readonly JobState[] = ['waiting', 'delayed', 'active', 'completed', 'failed'];

type Outcome = Parameters<typeof finishedFields>[0]['outcome'];

export function createRows(args: {
  client: DynamoDBClient;
  table: string;
  onError(error: unknown): void;
}): Rows {
  const { client, table, onError } = args;
  const dynamo = DynamoDBDocumentClient.from(client, { marshallOptions: { removeUndefinedValues: true } });
  const dedupe = createDedupeRows({ dynamo, table });
  const keepNewest = createKeepNewest({ dynamo, table, onError });

  async function read(ref: JobRef): Promise<unknown> {
    const command = new GetCommand({ TableName: table, Key: jobKey(ref), ConsistentRead: true });
    return (await dynamo.send(command)).Item;
  }

  async function apply(change: Change): Promise<unknown> {
    const command = new UpdateCommand({ ...updateInput({ table, change }), ReturnValues: 'ALL_NEW' });
    return (await unlessRejected(() => dynamo.send(command)))?.Attributes;
  }

  async function finish(lease: Lease, outcome: Outcome): Promise<boolean> {
    const key = jobKey(lease.job);
    const fields = finishedFields({ job: lease.job, outcome });
    if (fields.expiresAtMs <= fields.finishedAt) return deleteHeld({ key, token: lease.token });
    const expected = { token: lease.token };
    const remove = ['token', 'version', ...(outcome.state === 'completed' ? ['childResults'] : [])];
    if ((await apply({ key, expected, set: fields, remove })) === undefined) return false;
    await keepNewest({ job: lease.job, state: outcome.state });
    return true;
  }

  async function deleteHeld({ key, token }: { key: Change['key']; token: string }): Promise<boolean> {
    const command = new DeleteCommand({
      TableName: table,
      Key: key,
      ConditionExpression: '#token = :token',
      ExpressionAttributeNames: { '#token': 'token' },
      ExpressionAttributeValues: { ':token': token },
    });
    return (await unlessRejected(() => dynamo.send(command))) !== null;
  }

  async function removeIn(ref: JobRef, states: readonly JobState[]): Promise<unknown> {
    const values = states.map((state) => [`:${state}`, state]);
    const command = new DeleteCommand({
      TableName: table,
      Key: jobKey(ref),
      ConditionExpression: `#state IN (${values.map(([name]) => name).join(', ')})`,
      ExpressionAttributeNames: { '#state': 'state' },
      ExpressionAttributeValues: Object.fromEntries(values),
      ReturnValues: 'ALL_OLD',
    });
    return (await unlessRejected(() => dynamo.send(command)))?.Attributes;
  }

  async function toLease(args: {
    ref: JobRef;
    row: unknown;
    token: string;
    stalled: boolean;
  }): Promise<RowClaim> {
    const { ref, row, token, stalled } = args;
    try {
      return { job: decodeItem(row), token, stalled };
    } catch (error) {
      const key = jobKey(ref);
      const set = finishedFields({
        job: { ...ref, opts: {} },
        outcome: { state: 'failed', error: String(error) },
      });
      await apply({ key, expected: { token }, set, remove: ['token', 'version'] });
      return 'outdated';
    }
  }

  /** The message came back while the row was claimed, so the worker that had it is gone. */
  async function takeOver(args: {
    ref: JobRef;
    row: unknown;
    version: string;
    token: string;
  }): Promise<RowClaim> {
    const { ref, row, version, token } = args;
    const fields = readObject(row, 'item');
    const { token: holder, version: current } = fields;
    if (typeof holder !== 'string')
      return current === version ? { dueAt: readNumber(fields, 'runAt') } : 'outdated';
    if (holder === token) return toLease({ ref, row, token, stalled: false });
    const taken = await apply({
      key: jobKey(ref),
      expected: { version, token: holder },
      set: { token, startedAt: Date.now() },
      add: { attemptsMade: 1, stalledCount: 1 },
    });
    return taken ? toLease({ ref, row: taken, token, stalled: true }) : 'outdated';
  }

  async function* rowsOf(query: {
    queue: string;
    ProjectionExpression?: string;
  }): AsyncGenerator<Record<string, unknown>> {
    const { queue, ...rest } = query;
    const input = {
      TableName: table,
      ConsistentRead: true,
      KeyConditionExpression: 'pk = :pk',
      ExpressionAttributeValues: { ':pk': jobKey({ queue, id: '' }).pk },
      ...rest,
      ...(rest.ProjectionExpression ? { ExpressionAttributeNames: { '#state': 'state' } } : {}),
    };
    for await (const { Items = [] } of paginateQuery({ client: dynamo }, input)) {
      yield* Items.filter((item) => !isExpired(item));
    }
  }

  return {
    dedupe,
    children: createChildRows({ dynamo, table, read, keepNewest }),
    runNow: createRunNow({ read, apply }),
    redrive: createRedrive(apply),

    async add({ job, version }) {
      const command = new PutCommand(addInput({ table, job, version }));
      return (await unlessRejected(() => dynamo.send(command))) !== null;
    },

    async claim({ version, ...ref }) {
      const token = randomUUID();
      const claimed = await apply({
        key: jobKey(ref),
        expected: { version, token: undefined },
        dueBy: Date.now(),
        set: { state: 'active', token, startedAt: Date.now() },
        add: { attemptsMade: 1 },
      });
      if (claimed) return toLease({ ref, row: claimed, token, stalled: false });
      const row = await read(ref);
      return row === undefined || isExpired(row) ? 'missing' : takeOver({ ref, row, version, token });
    },

    async requeue({ lease, retry }) {
      const change =
        retry === undefined
          ? { set: { state: 'waiting' }, add: { attemptsMade: -1 } }
          : { set: { state: 'delayed', runAt: retry.runAt, error: shorten(retry.error) } };
      const requeued = await apply({
        key: jobKey(lease.job),
        expected: { token: lease.token },
        remove: ['token'],
        ...change,
      });
      return requeued !== undefined;
    },

    async update({ lease, change }) {
      const set = Object.fromEntries(
        Object.entries(change).map(([name, value]) => [name, JSON.stringify(value)]),
      );
      return (await apply({ key: jobKey(lease.job), expected: { token: lease.token }, set })) !== undefined;
    },

    complete: ({ lease, result }) => finish(lease, { state: 'completed', result: JSON.stringify(result) }),

    fail: ({ lease, error }) => finish(lease, { state: 'failed', error }),

    async addFailed(args) {
      await dynamo.send(new PutCommand({ TableName: table, Item: failedItem(args) }));
      await keepNewest({ job: args.job, state: 'failed' });
    },

    async remove(ref) {
      const row = await removeIn(ref, ['waiting', 'delayed']);
      if (row === undefined) return false;
      for (const job of skipCorrupt(() => decodeItem(row))) await dedupe.release(job);
      return true;
    },

    removeFailed: async (ref) => (await removeIn(ref, ['failed'])) !== undefined,

    async get(ref) {
      const row = await read(ref);
      return row === undefined || isExpired(row) ? null : decodeItem(row);
    },

    async list({ queue, state, limit }) {
      const found: Record<string, unknown>[] = [];
      for await (const row of rowsOf({ queue })) if (row['state'] === state) found.push(row);
      return found
        .toSorted((a, b) => String(a['position']).localeCompare(String(b['position'])))
        .flatMap((row) => skipCorrupt(() => decodeItem(row)))
        .slice(0, limit);
    },

    async counts({ queue }) {
      const counts: Record<JobState, number> = { waiting: 0, delayed: 0, active: 0, completed: 0, failed: 0 };
      const ProjectionExpression = '#state, expiresAtMs';
      for await (const row of rowsOf({ queue, ProjectionExpression })) {
        for (const state of STATES) if (row['state'] === state) counts[state] += 1;
      }
      return counts;
    },

    rateLimit: (limit) => takeRateLimit({ dynamo, table, ...limit }),
    ...createPauseRow({ dynamo, table }),
  };
}

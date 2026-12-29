import { randomUUID } from 'node:crypto';
import type { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DeleteCommand, DynamoDBDocumentClient, PutCommand, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { readObject, readString } from '../../codec.js';
import { expiryOf } from '../../retention.js';
import type { Backend, JobOptions, JobRef, Lease, NewJob } from '../../types.js';
import { decodeItem, newItem } from './item.js';
import { dueKey, jobKey, nextInsertionKey, pendingKey, stateKey } from './keys.js';
import { type Candidate, createQueries, type JobQueries } from './queries.js';
import { takeRateLimit } from './rate-limit.js';
import { ttlAttribute } from './table.js';
import { type Change, unlessRejected, updateInput } from './update.js';

export const MAX_PAYLOAD_BYTES = 350_000;
const MAX_ERROR_LENGTH = 10_000;

type LeaseChanges = Pick<
  Backend,
  'extend' | 'complete' | 'retry' | 'fail' | 'release' | 'remove' | 'rateLimit'
>;

export interface JobStore extends JobQueries, LeaseChanges {
  dynamo: DynamoDBDocumentClient;
  add(job: NewJob): Promise<string | null>;
  undoAdd(args: { job: JobRef; version: string }): Promise<void>;
  claim(args: { queue: string; candidate: Candidate; leaseMs: number }): Promise<Lease | null>;
}

interface Held {
  token: string;
  job: JobRef & { opts: JobOptions };
}

export function createStore({ client, table }: { client: DynamoDBClient; table: string }): JobStore {
  const dynamo = DynamoDBDocumentClient.from(client, { marshallOptions: { removeUndefinedValues: true } });
  const insertionKeys = new WeakMap<Lease, string>();

  async function apply(change: Change): Promise<boolean> {
    const command = new UpdateCommand(updateInput({ table, change }));
    return (await unlessRejected(dynamo.send(command))) !== null;
  }

  function settle(held: Held, change: Pick<Change, 'set' | 'add'>): Promise<boolean> {
    return apply({
      key: jobKey(held.job),
      expected: { attribute: 'token', value: held.token },
      remove: ['token', 'leaseUntil', 'gsi2pk'],
      ...change,
    });
  }

  function finish(
    held: Held,
    outcome: { state: 'completed'; result: string } | { state: 'failed'; error: string },
  ): Promise<boolean> {
    const finishedAt = Date.now();
    const { queue, opts } = held.job;
    const expiry = expiryOf({ opts, state: outcome.state, finishedAt });
    const expiresAtMs = Math.min(expiry, Number.MAX_SAFE_INTEGER);
    return settle(held, {
      set: {
        ...outcome,
        finishedAt,
        expiresAtMs,
        [ttlAttribute]: Math.ceil(expiresAtMs / 1_000),
        gsi3pk: stateKey({ queue, state: outcome.state }),
      },
    });
  }

  function failWith(held: Held, error: string): Promise<boolean> {
    return finish(held, { state: 'failed', error: error.slice(0, MAX_ERROR_LENGTH) });
  }

  return {
    ...createQueries({ dynamo, table }),
    dynamo,

    async add(job) {
      const item = newItem(job);
      const command = new PutCommand({
        TableName: table,
        Item: item,
        ConditionExpression: 'attribute_not_exists(pk) OR expiresAtMs <= :now OR version = :version',
        ExpressionAttributeValues: { ':now': Date.now(), ':version': item.version },
      });
      return (await unlessRejected(dynamo.send(command))) && item.version;
    },

    async undoAdd({ job, version }) {
      const command = new DeleteCommand({
        TableName: table,
        Key: { pk: jobKey(job) },
        ConditionExpression: 'version = :version',
        ExpressionAttributeValues: { ':version': version },
      });
      await unlessRejected(dynamo.send(command));
    },

    async claim({ queue, candidate, leaseMs }) {
      const token = randomUUID();
      const change = claimChange({ queue, candidate, token, leaseMs });
      const command = new UpdateCommand({ ...updateInput({ table, change }), ReturnValues: 'ALL_NEW' });
      const claimed = await unlessRejected(dynamo.send(command));
      if (!claimed) return null;
      try {
        const lease = { job: decodeItem(claimed.Attributes), token, stalled: candidate.stalled };
        insertionKeys.set(lease, readString(readObject(claimed.Attributes, 'item'), 'gsi3sk'));
        return lease;
      } catch (error) {
        await failWith({ token, job: { queue, id: candidate.id, opts: {} } }, String(error));
        return null;
      }
    },

    extend({ lease, leaseMs }) {
      return apply({
        key: jobKey(lease.job),
        expected: { attribute: 'token', value: lease.token },
        set: { leaseUntil: Date.now() + leaseMs },
      });
    },

    complete: ({ lease, result }) => finish(lease, { state: 'completed', result: JSON.stringify(result) }),

    fail: ({ lease, error }) => failWith(lease, error),

    retry({ lease, error, runAt }) {
      const { queue, createdAt, opts } = lease.job;
      const insertionKey = insertionKeys.get(lease) ?? nextInsertionKey(createdAt);
      return settle(lease, {
        set: {
          state: 'delayed',
          error: error.slice(0, MAX_ERROR_LENGTH),
          runAt,
          gsi1pk: pendingKey({ queue, priority: opts.priority }),
          gsi1sk: dueKey({ runAt, insertionKey }),
          gsi3pk: stateKey({ queue, state: 'delayed' }),
        },
      });
    },

    release({ lease }) {
      const { queue, opts } = lease.job;
      return settle(lease, {
        set: {
          state: 'waiting',
          gsi1pk: pendingKey({ queue, priority: opts.priority }),
          gsi3pk: stateKey({ queue, state: 'waiting' }),
        },
        add: { attemptsMade: -1 },
      });
    },

    async remove(ref) {
      const command = new DeleteCommand({
        TableName: table,
        Key: { pk: jobKey(ref) },
        ConditionExpression: '#state IN (:waiting, :delayed)',
        ExpressionAttributeNames: { '#state': 'state' },
        ExpressionAttributeValues: { ':waiting': 'waiting', ':delayed': 'delayed' },
      });
      return (await unlessRejected(dynamo.send(command))) !== null;
    },

    rateLimit: (limit) => takeRateLimit({ dynamo, table, ...limit }),
  };
}

function claimChange(args: { queue: string; candidate: Candidate; token: string; leaseMs: number }): Change {
  const { queue, candidate, token, leaseMs } = args;
  const now = Date.now();
  const activeKey = stateKey({ queue, state: 'active' });
  return {
    key: jobKey({ queue, id: candidate.id }),
    expected: { attribute: 'version', value: candidate.version },
    set: {
      state: 'active',
      token,
      startedAt: now,
      leaseUntil: now + leaseMs,
      gsi2pk: activeKey,
      gsi3pk: activeKey,
    },
    add: { attemptsMade: 1, stalledCount: candidate.stalled ? 1 : 0 },
    remove: ['gsi1pk'],
  };
}

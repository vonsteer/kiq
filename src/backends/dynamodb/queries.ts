import {
  type DynamoDBDocumentClient,
  GetCommand,
  paginateQuery,
  type QueryCommandInput,
} from '@aws-sdk/lib-dynamodb';
import { readNumber, readObject, readString, skipCorrupt } from '../../codec.js';
import type { Backend, JobRecord, JobRef, JobState } from '../../types.js';
import { decodeItem, isExpired } from './item.js';
import { firstDueKeyAfter, jobKey, pendingKey, stateKey } from './keys.js';
import { take } from './take.js';

export interface Candidate {
  id: string;
  version: string;
  stalled: boolean;
}

export interface OpenJob extends Candidate {
  availableAt: number;
}

export interface JobQueries extends Pick<Backend, 'get' | 'list' | 'counts'> {
  findOpen(ref: JobRef): Promise<OpenJob | null>;
  dueJobs(args: {
    queue: string;
    priorities: number[];
    at: number;
    pageSize: number;
  }): AsyncGenerator<Candidate>;
}

const LIST_PAGE = 100;

export function createQueries(args: { dynamo: DynamoDBDocumentClient; table: string }): JobQueries {
  const { dynamo, table } = args;

  async function readItem(ref: JobRef): Promise<unknown> {
    const { Item } = await dynamo.send(
      new GetCommand({ TableName: table, Key: { pk: jobKey(ref) }, ConsistentRead: true }),
    );
    return Item;
  }

  async function readRecords(ref: JobRef): Promise<JobRecord[]> {
    const item = await readItem(ref);
    return item === undefined ? [] : skipCorrupt(() => decodeItem(item));
  }

  async function* entries(
    query: Omit<QueryCommandInput, 'TableName'>,
    pageSize: number,
  ): AsyncGenerator<Record<string, unknown>> {
    const pages = paginateQuery({ client: dynamo, pageSize }, { TableName: table, ...query });
    for await (const page of pages) yield* page.Items ?? [];
  }

  async function count(args: { queue: string; state: JobState }): Promise<number> {
    let total = 0;
    const query = { TableName: table, ...unexpiredJobs(args), Select: 'COUNT' as const };
    for await (const page of paginateQuery({ client: dynamo }, query)) total += page.Count ?? 0;
    return total;
  }

  return {
    async get(ref) {
      const item = await readItem(ref);
      return item === undefined || isExpired(item) ? null : decodeItem(item);
    },

    async list({ queue, state, limit }) {
      const from = entries(unexpiredJobs({ queue, state }), LIST_PAGE);
      const jobs: JobRecord[] = [];
      while (jobs.length < limit) {
        const batch = await take({ from, count: Math.min(limit - jobs.length, LIST_PAGE) });
        if (batch.length === 0) break;
        const records = await Promise.all(
          batch.map((item) => readRecords({ queue, id: readString(item, 'id') })),
        );
        jobs.push(...records.flat().filter((job) => job.state === state));
      }
      return jobs;
    },

    async counts({ queue }) {
      const [waiting, delayed, active, completed, failed] = await Promise.all([
        count({ queue, state: 'waiting' }),
        count({ queue, state: 'delayed' }),
        count({ queue, state: 'active' }),
        count({ queue, state: 'completed' }),
        count({ queue, state: 'failed' }),
      ]);
      return { waiting, delayed, active, completed, failed };
    },

    async findOpen(ref) {
      const { Item } = await dynamo.send(
        new GetCommand({
          TableName: table,
          Key: { pk: jobKey(ref) },
          ConsistentRead: true,
          ProjectionExpression: 'id, version, #state, runAt, leaseUntil',
          ExpressionAttributeNames: { '#state': 'state' },
        }),
      );
      return Item ? decodeOpenJob(Item) : null;
    },

    async *dueJobs({ queue, priorities, at, pageSize }) {
      const stalled = entries(expiredLeases({ queue, at }), pageSize);
      for await (const entry of stalled) yield decodeCandidate({ entry, stalled: true });
      for (const priority of priorities) {
        const pending = entries(pendingJobs({ queue, priority, at }), pageSize);
        for await (const entry of pending) yield decodeCandidate({ entry, stalled: false });
      }
    },
  };
}

function unexpiredJobs(args: { queue: string; state: JobState }): Omit<QueryCommandInput, 'TableName'> {
  return {
    IndexName: 'GSI3',
    KeyConditionExpression: 'gsi3pk = :pk',
    FilterExpression: 'attribute_not_exists(expiresAtMs) OR expiresAtMs > :now',
    ExpressionAttributeValues: { ':pk': stateKey(args), ':now': Date.now() },
  };
}

function expiredLeases({ queue, at }: { queue: string; at: number }): Omit<QueryCommandInput, 'TableName'> {
  return {
    IndexName: 'GSI2',
    KeyConditionExpression: 'gsi2pk = :pk AND leaseUntil <= :at',
    ExpressionAttributeValues: { ':pk': stateKey({ queue, state: 'active' }), ':at': at },
  };
}

function pendingJobs(args: {
  queue: string;
  priority: number;
  at: number;
}): Omit<QueryCommandInput, 'TableName'> {
  return {
    IndexName: 'GSI1',
    KeyConditionExpression: 'gsi1pk = :pk AND gsi1sk < :after',
    ExpressionAttributeValues: { ':pk': pendingKey(args), ':after': firstDueKeyAfter(args.at) },
  };
}

function decodeCandidate({ entry, stalled }: { entry: unknown; stalled: boolean }): Candidate {
  const fields = readObject(entry, 'index entry');
  return { id: readString(fields, 'id'), version: readString(fields, 'version'), stalled };
}

function decodeOpenJob(item: Record<string, unknown>): OpenJob | null {
  const state = readString(item, 'state');
  if (state === 'completed' || state === 'failed') return null;
  const stalled = state === 'active';
  return {
    ...decodeCandidate({ entry: item, stalled }),
    availableAt: readNumber(item, stalled ? 'leaseUntil' : 'runAt'),
  };
}

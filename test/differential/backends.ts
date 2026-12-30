import { randomUUID } from 'node:crypto';
import { CreateTableCommand, DeleteTableCommand, DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { CreateQueueCommand, DeleteQueueCommand, SQSClient } from '@aws-sdk/client-sqs';
import { Redis } from 'ioredis';
import pg from 'pg';
import { dynamoBackend, tableDefinition } from '../../src/backends/dynamodb/index.js';
import { migrations, postgresBackend } from '../../src/backends/postgres/index.js';
import { redisBackend } from '../../src/backends/redis/index.js';
import { createKiq, type Kiq } from '../../src/kiq.js';
import type { Backend } from '../../src/types.js';
import { sqsWakeUp } from '../../src/wake-ups/sqs.js';
import { aws, postgresUrl, redisUrl } from '../env.js';

export interface OpenBackend {
  backend: Backend;
  close(): Promise<void>;
}

/** Opens a backend with nothing in it, for one queue. */
export type BackendOpener = (queue: string) => Promise<OpenBackend>;

export async function openRedis(): Promise<OpenBackend> {
  const prefix = `diff-${randomUUID()}`;
  const client = new Redis(redisUrl);
  return {
    backend: redisBackend({ client, prefix }),
    async close() {
      await client.quit();
      await removeKeys(prefix);
    },
  };
}

export async function openPostgres(): Promise<OpenBackend> {
  const schema = `kiq_diff_${randomUUID().replaceAll('-', '')}`;
  const pool = new pg.Pool({ connectionString: postgresUrl });
  for (const sql of migrations(schema)) await pool.query(sql);
  return {
    backend: postgresBackend({ pool, schema }),
    async close() {
      await pool.query(`DROP SCHEMA ${schema} CASCADE`);
      await pool.end();
    },
  };
}

export async function openDynamo(): Promise<OpenBackend> {
  const { client, table, close } = await openTable();
  return { backend: dynamoBackend({ client, table }), close };
}

export async function openSqs(queue: string): Promise<OpenBackend> {
  const { client: dynamo, table, close } = await openTable();
  const sqs = new SQSClient(aws);
  const queueUrl = (name: string): string => `${aws.endpoint}/${aws.credentials.accessKeyId}/${name}`;
  await sqs.send(new CreateQueueCommand({ QueueName: queue }));
  return {
    backend: dynamoBackend({ client: dynamo, table, wakeUp: sqsWakeUp({ client: sqs, queueUrl }) }),
    async close() {
      await sqs.send(new DeleteQueueCommand({ QueueUrl: queueUrl(queue) }));
      sqs.destroy();
      await close();
    },
  };
}

export async function removeKeys(prefix: string): Promise<void> {
  const client = new Redis(redisUrl);
  const keys = await client.keys(`${prefix}*`);
  if (keys.length > 0) await client.unlink(...keys);
  await client.quit();
}

/** A kiq as a process of its own would have it. `kill` cuts it off from the backend for good. */
export function startProcess(backend: Backend): { kiq: Kiq; kill(): void } {
  let killed = false;
  const cutOff = async (): Promise<never> => {
    throw new Error('this process was killed');
  };
  const connection = new Proxy(backend, {
    get: (target, key) => (killed ? cutOff : Reflect.get(target, key)),
  });
  return {
    kiq: createKiq({ backend: connection, idleWait: { minMs: 50, maxMs: 50 } }),
    kill() {
      killed = true;
    },
  };
}

async function openTable(): Promise<{ client: DynamoDBClient; table: string; close(): Promise<void> }> {
  const table = `kiq-diff-${randomUUID()}`;
  const client = new DynamoDBClient(aws);
  await client.send(new CreateTableCommand(tableDefinition(table)));
  return {
    client,
    table,
    async close() {
      await client.send(new DeleteTableCommand({ TableName: table }));
      client.destroy();
    },
  };
}

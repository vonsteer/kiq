import { CreateTableCommand, DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { CreateQueueCommand, SQSClient } from '@aws-sdk/client-sqs';
import type { Backend } from '@vonsteer/kiq';
import { dynamoBackend, tableDefinition } from '@vonsteer/kiq/dynamodb';
import { migrations, postgresBackend } from '@vonsteer/kiq/postgres';
import { sqsWakeUp } from '@vonsteer/kiq/sqs';
import pg from 'pg';
import { aws, postgresUrl } from '../env.ts';

export type Kind = 'postgres' | 'sqs';

interface SoakBackend {
  backend: Backend;
  setUp(): Promise<void>;
  tearDown(): Promise<void>;
}

/** `name` is the Postgres schema, or the DynamoDB table and the SQS queue. */
export function soakBackend({ kind, name }: { kind: Kind; name: string }): SoakBackend {
  return kind === 'postgres' ? onPostgres(name) : onSqs(name);
}

function onPostgres(schema: string): SoakBackend {
  const pool = new pg.Pool({ connectionString: postgresUrl });
  return {
    backend: postgresBackend({ pool, schema }),
    async setUp() {
      for (const sql of migrations(schema)) await pool.query(sql);
    },
    async tearDown() {
      await pool.query(`DROP SCHEMA "${schema}" CASCADE`);
      await pool.end();
    },
  };
}

function onSqs(name: string): SoakBackend {
  const sqs = new SQSClient(aws);
  const dynamo = new DynamoDBClient(aws);
  const queueUrl = (queue: string): string => `${aws.endpoint}/${aws.credentials.accessKeyId}/${queue}`;
  return {
    backend: dynamoBackend({ client: dynamo, table: name, wakeUp: sqsWakeUp({ client: sqs, queueUrl }) }),
    async setUp() {
      await dynamo.send(new CreateTableCommand(tableDefinition(name)));
      await sqs.send(new CreateQueueCommand({ QueueName: name }));
    },
    async tearDown() {
      sqs.destroy();
      dynamo.destroy();
    },
  };
}

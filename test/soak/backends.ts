import type { Backend } from '@vonsteer/kiq';
import { migrations, postgresBackend } from '@vonsteer/kiq/postgres';
import { sqsBackend } from '@vonsteer/kiq/sqs';
import pg from 'pg';
import { postgresUrl } from '../env.ts';
import { connectAws } from '../sqs-setup.ts';

export type Kind = 'postgres' | 'sqs';

interface SoakBackend {
  backend: Backend;
  setUp(): Promise<void>;
  tearDown(): Promise<void>;
}

/** `name` is the Postgres schema, or the queue on SQS. */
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
  const { options, create, createQueue, close } = connectAws(name);
  return {
    backend: sqsBackend(options),
    async setUp() {
      await create();
      await createQueue(name);
    },
    tearDown: close,
  };
}

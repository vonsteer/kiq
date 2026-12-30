import { decodeDeduplication, readNumber, readObject, readString } from '../../codec.js';
import type { AddResult, Deduplication, JobRecord, JobRef } from '../../types.js';
import addDeduplicatedSql from './add-deduplicated.sql';
import holdSql from './hold-deduplication.sql';
import releaseSql from './release-deduplication.sql';
import sweepSql from './sweep-deduplications.sql';
import type { Queryable } from './transaction.js';

export type Statement = (values: unknown[]) => Promise<{ rows: unknown[]; changed: boolean }>;

/** Keeps which job holds a deduplication id. An id counts as free once its job finished or is gone. */
export interface PostgresDedupe {
  /** `values` are those of `add.sql`. */
  add(args: { deduplication: Deduplication; values: unknown[] }): Promise<AddResult>;
  /** Never rejects, because the job already finished. */
  finished(job: JobRecord): Promise<void>;
  /** Takes the row that `remove.sql` returns. */
  removed(ref: JobRef, row: unknown): Promise<void>;
  /** Takes the row that `run-now.sql` returns. */
  runsAgain(ref: JobRef, row: unknown): Promise<void>;
}

export function postgresDedupe(args: {
  statement: (sql: string, clientOf?: () => Queryable) => Statement;
  inTransaction: () => Queryable;
}): PostgresDedupe {
  const { statement, inTransaction } = args;
  const run = {
    add: statement(addDeduplicatedSql, inTransaction),
    hold: statement(holdSql, inTransaction),
    release: statement(releaseSql, inTransaction),
    sweep: statement(sweepSql),
  };

  return {
    async add({ deduplication: { id: key, ttlMs }, values }) {
      const endsAt = ttlMs === undefined ? null : Date.now() + ttlMs;
      const { rows } = await run.add([...values, key, endsAt]);
      const reply = readObject(rows[0], 'added job');
      return { id: readString(reply, 'id'), created: reply['created'] === true };
    },

    async finished({ queue, id, createdAt, opts: { deduplication } }) {
      if (!deduplication) return;
      const freed =
        deduplication.ttlMs === undefined
          ? run.release([queue, deduplication.id, id, createdAt])
          : run.sweep([Date.now()]);
      await freed.catch(() => {});
    },

    async removed({ queue, id }, row) {
      const fields = readObject(row, 'removed job');
      if (fields['deduplication'] === null) return;
      const { id: key } = decodeDeduplication(fields['deduplication']);
      await run.release([queue, key, id, readNumber(fields, 'created_at')]);
    },

    async runsAgain({ queue, id }, row) {
      const fields = readObject(row, 'job');
      if (fields['deduplication'] === null) return;
      const { id: key, ttlMs } = decodeDeduplication(fields['deduplication']);
      if (ttlMs === undefined) await run.hold([queue, key, id, readNumber(fields, 'created_at')]);
    },
  };
}

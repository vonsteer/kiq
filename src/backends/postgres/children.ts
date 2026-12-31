import { refKey } from '../../children.js';
import { readObject, readString } from '../../codec.js';
import type { ChildRef, ChildStore, JobRef } from '../../types.js';
import addParentSql from './add-parent.sql';
import childResultsSql from './child-results.sql';
import type { Statement } from './dedupe.js';
import deleteExpiredSql from './delete-expired.sql';
import type { Finish } from './finish.js';
import recordChildSql from './record-child.sql';
import type { Queryable } from './transaction.js';

export interface PostgresChildren extends ChildStore {
  /** Adds a job that waits for children. `values` are the first ten of `add.sql`. */
  addParent(args: {
    ref: JobRef;
    parent: unknown;
    children: ChildRef[];
    values: unknown[];
  }): Promise<boolean>;
}

export function postgresChildren(args: {
  statement: (sql: string, clientOf: () => Queryable) => Statement;
  inTransaction: () => Queryable;
  finish: Finish;
}): PostgresChildren {
  const { statement, inTransaction, finish } = args;
  const run = {
    addParent: statement(addParentSql, inTransaction),
    deleteExpired: statement(deleteExpiredSql, inTransaction),
    record: statement(recordChildSql, inTransaction),
    results: statement(childResultsSql, inTransaction),
  };

  return {
    async addParent({ ref, parent, children, values }) {
      await run.deleteExpired([ref.queue, ref.id, Date.now()]);
      const family = [JSON.stringify(parent), JSON.stringify(children), children.map(refKey)];
      return (await run.addParent([...values, ...family])).changed;
    },

    async record({ parent, child, result }) {
      await run.record([parent.queue, parent.id, child, JSON.stringify(result)]);
    },

    failParent: ({ parent, child, error }) => finish({ job: parent, child, state: 'failed', error }),

    async results({ queue, id }) {
      const { rows } = await run.results([queue, id]);
      const fields = rows.map((row) => readObject(row, 'child'));
      return new Map(fields.map((row) => [readString(row, 'child'), row['result']]));
    },
  };
}

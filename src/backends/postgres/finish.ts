import { AFTER_CHILDREN } from '../../children.js';
import { expiryOf, keepCountOf } from '../../retention.js';
import type { JobOptions, JobRef } from '../../types.js';
import type { Statement } from './dedupe.js';
import finishSql from './finish.sql';
import type { Queryable } from './transaction.js';

export type Ending = { state: 'completed'; result: unknown } | { state: 'failed'; error: string };

/** Finishes a job that a worker runs with `token`, or that waits for `child`. */
export type Finish = (
  args: { job: JobRef & { opts: JobOptions } } & Ending & ({ token: string } | { child: string }),
) => Promise<boolean>;

export function postgresFinish(args: {
  statement: (sql: string, clientOf: () => Queryable) => Statement;
  inTransaction: () => Queryable;
}): Finish {
  const run = args.statement(finishSql, args.inTransaction);
  return async (ended) => {
    const { job, state } = ended;
    const finishedAt = Date.now();
    const { changed } = await run([
      job.queue,
      job.id,
      'token' in ended ? ended.token : null,
      state,
      finishedAt,
      expiryOf({ opts: job.opts, state, finishedAt }),
      ended.state === 'completed' ? JSON.stringify(ended.result) : null,
      ended.state === 'failed' ? JSON.stringify(ended.error) : null,
      keepCountOf({ opts: job.opts, state }) || null,
      'child' in ended ? ended.child : null,
      AFTER_CHILDREN,
    ]);
    return changed;
  };
}

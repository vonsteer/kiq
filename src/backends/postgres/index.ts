import { randomUUID } from 'node:crypto';
import type { Pool } from 'pg';
import { createBell } from '../../bell.js';
import { decodeJob, readNumber, readObject, readString, skipCorrupt } from '../../codec.js';
import { expiryOf, keepCountOf } from '../../retention.js';
import type { AddResult, Backend, JobOptions, JobRecord, JobRef, Lease, NewJob } from '../../types.js';
import addSql from './add.sql';
import claimSql from './claim.sql';
import countsSql from './counts.sql';
import { postgresDedupe, type Statement } from './dedupe.js';
import { postgresEvents } from './events.js';
import extendSql from './extend.sql';
import finishSql from './finish.sql';
import getSql from './get.sql';
import listSql from './list.sql';
import { createListen } from './listener.js';
import nextRunAtSql from './next-run-at.sql';
import pauseSql from './pause.sql';
import pausedQueuesSql from './paused-queues.sql';
import rateLimitSql from './rate-limit.sql';
import releaseSql from './release.sql';
import removeSql from './remove.sql';
import resumeSql from './resume.sql';
import retrySql from './retry.sql';
import runNowSql from './run-now.sql';
import { DEFAULT_SCHEMA, schemaWriter } from './schema.js';
import { type Queryable, trackTransactions } from './transaction.js';
import updateSql from './update.sql';
import { postgresWakeUp } from './wake-up.js';

export { migrations } from './schema.js';

export interface PostgresBackendOptions {
  pool: Pool;
  schema?: string;
  /** Whether a new job wakes idle workers. This holds one connection of the pool. `true` if left out. */
  wakeUp?: boolean;
}

export interface PostgresBackend extends Backend {
  /**
   * Adds, cancels and reads the jobs of `fn` through the client of your open transaction, so new jobs
   * exist only if it commits. You begin and commit it yourself.
   */
  inTransaction<T>(client: Queryable, fn: () => Promise<T>): Promise<T>;
}

interface HeldJob {
  job: JobRef & { opts: JobOptions };
  token: string;
}

interface Finish {
  state: 'completed' | 'failed';
  result?: unknown;
  error?: string;
}

/** Keeps jobs in Postgres. Run `migrations()` first. */
export function postgresBackend(options: PostgresBackendOptions): PostgresBackend {
  const { pool, schema = DEFAULT_SCHEMA } = options;
  const inSchema = schemaWriter(schema);
  const transactions = trackTransactions();
  const listen = createListen(pool);
  const wakeUp =
    options.wakeUp === false ? createBell() : postgresWakeUp({ pool, schema, transactions, listen });
  const canListen = pool.options.max > 1;

  function statement(sql: string, clientOf: () => Queryable = () => pool): Statement {
    const text = inSchema(sql);
    return async (values) => {
      const { rows, rowCount } = await clientOf().query(text, values);
      return { rows, changed: rowCount === 1 };
    };
  }

  const inTransaction = (): Queryable => transactions.current() ?? pool;
  const run = {
    add: statement(addSql, inTransaction),
    claim: statement(claimSql),
    counts: statement(countsSql),
    extend: statement(extendSql),
    finish: statement(finishSql),
    get: statement(getSql, inTransaction),
    list: statement(listSql),
    nextRunAt: statement(nextRunAtSql),
    pause: statement(pauseSql),
    pausedQueues: statement(pausedQueuesSql),
    rateLimit: statement(rateLimitSql),
    release: statement(releaseSql),
    remove: statement(removeSql, inTransaction),
    resume: statement(resumeSql),
    retry: statement(retrySql),
    runNow: statement(runNowSql, inTransaction),
    update: statement(updateSql),
  };
  const dedupe = postgresDedupe({ statement, inTransaction });

  async function store(job: NewJob): Promise<AddResult> {
    const { queue, id, name, data, meta, opts, runAt, createdAt } = job;
    const now = Date.now();
    const state = runAt > now ? 'delayed' : 'waiting';
    const json = [data, meta, opts].map((value) => JSON.stringify(value));
    const values = [queue, id, name, ...json, opts.priority ?? 0, state, runAt, createdAt, now];
    if (opts.deduplication) return dedupe.add({ deduplication: opts.deduplication, values });
    return { id, created: (await run.add(values)).changed };
  }

  async function finish({ job, token }: HeldJob, { state, result, error }: Finish): Promise<boolean> {
    const finishedAt = Date.now();
    const expiresAt = expiryOf({ opts: job.opts, state, finishedAt });
    const { changed } = await run.finish([
      job.queue,
      job.id,
      token,
      state,
      finishedAt,
      expiresAt,
      JSON.stringify(result),
      JSON.stringify(error),
      keepCountOf({ opts: job.opts, state }) || null,
    ]);
    return changed;
  }

  async function finishLease(lease: Lease, ending: Finish): Promise<boolean> {
    const finished = await finish(lease, ending);
    if (finished) await dedupe.finished(lease.job);
    return finished;
  }

  async function leaseOrFail(row: unknown, token: string): Promise<Lease[]> {
    const fields = readObject(row, 'row');
    try {
      return [{ job: decodeRow(fields), token, stalled: fields['stalled'] === true }];
    } catch (error) {
      const job = { queue: readString(fields, 'queue'), id: readString(fields, 'id'), opts: {} };
      await finish({ job, token }, { state: 'failed', error: String(error) });
      return [];
    }
  }

  return {
    name: 'postgres',
    capabilities: {
      priority: true,
      maxDelayMs: Number.POSITIVE_INFINITY,
      maxPayloadBytes: 64 * 1024 * 1024,
      keepCounts: true,
      deduplication: true,
      events: canListen,
    },

    async add(job) {
      const added = await store(job);
      if (added.created) await wakeUp.ring(job);
      return added;
    },

    async claim({ queue, max, leaseMs }) {
      const now = Date.now();
      const token = randomUUID();
      const { rows } = await run.claim([queue, now, max, token, now + leaseMs]);
      const leases = await Promise.all(rows.map((row) => leaseOrFail(row, token)));
      return leases.flat();
    },

    async extend({ lease: { job, token }, leaseMs }) {
      const { changed } = await run.extend([job.queue, job.id, token, Date.now() + leaseMs]);
      return changed;
    },

    async update({ lease: { job, token }, change }) {
      const { data, progress } = { data: undefined, progress: undefined, ...change };
      const values = [data, progress].map((value) => JSON.stringify(value));
      const { changed } = await run.update([job.queue, job.id, token, ...values]);
      return changed;
    },

    complete: ({ lease, result }) => finishLease(lease, { state: 'completed', result }),

    async retry({ lease: { job, token }, error, runAt }) {
      const { changed } = await run.retry([job.queue, job.id, token, runAt, JSON.stringify(error)]);
      if (changed) await wakeUp.ring(job);
      return changed;
    },

    fail: ({ lease, error }) => finishLease(lease, { state: 'failed', error }),

    async release({ lease: { job, token } }) {
      const { changed } = await run.release([job.queue, job.id, token]);
      if (changed) await wakeUp.ring(job);
      return changed;
    },

    async remove(ref) {
      const { rows, changed } = await run.remove([ref.queue, ref.id]);
      if (changed) await dedupe.removed(ref, rows[0]);
      return changed;
    },

    async runNow(ref) {
      const { rows, changed } = await run.runNow([ref.queue, ref.id, Date.now()]);
      if (!changed) return false;
      await dedupe.runsAgain(ref, rows[0]);
      await wakeUp.ring(ref);
      return true;
    },

    async get({ queue, id }) {
      const { rows } = await run.get([queue, id, Date.now()]);
      return rows.length === 0 ? null : decodeRow(rows[0]);
    },

    async list({ queue, state, limit }) {
      const { rows } = await run.list([queue, state, Date.now(), limit]);
      return rows.flatMap((row) => skipCorrupt(() => decodeRow(row)));
    },

    async counts({ queue }) {
      const { rows } = await run.counts([queue, Date.now()]);
      const fields = readObject(rows[0], 'counts');
      return {
        waiting: readNumber(fields, 'waiting'),
        delayed: readNumber(fields, 'delayed'),
        active: readNumber(fields, 'active'),
        completed: readNumber(fields, 'completed'),
        failed: readNumber(fields, 'failed'),
      };
    },

    async rateLimit({ key, max, windowMs }) {
      const now = Date.now();
      const { rows } = await run.rateLimit([key, now, now + windowMs, max]);
      const window = readObject(rows[0], 'rate limit');
      return readNumber(window, 'used') > max ? readNumber(window, 'ends_at') - now : 0;
    },

    async setPaused({ queue, paused }) {
      await (paused ? run.pause([queue]) : run.resume([queue]));
    },

    async pausedQueues() {
      const { rows } = await run.pausedQueues([]);
      return rows.map((row) => readString(readObject(row, 'paused queue'), 'queue'));
    },

    async nextRunAt({ queue }) {
      const { rows } = await run.nextRunAt([queue]);
      const first = readObject(rows[0], 'next run');
      return first['run_at'] === null ? Number.POSITIVE_INFINITY : readNumber(first, 'run_at');
    },

    watch: wakeUp.watch,
    ...(canListen && { events: postgresEvents({ pool, schema, listen }) }),
    inTransaction: transactions.run,

    async close() {},
  };
}

function decodeRow(row: unknown): JobRecord {
  const fields = readObject(row, 'row');
  return decodeJob({
    ...fields,
    runAt: fields['run_at'],
    createdAt: fields['created_at'],
    attemptsMade: fields['attempts_made'],
    stalledCount: fields['stalled_count'],
    startedAt: fields['started_at'],
    finishedAt: fields['finished_at'],
  });
}

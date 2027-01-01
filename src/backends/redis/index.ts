import { randomUUID } from 'node:crypto';
import { createBell } from '../../bell.js';
import { skipCorrupt } from '../../codec.js';
import { createRemoteBell } from '../../remote-bell.js';
import { expiryOf, keepCountOf } from '../../retention.js';
import type { Backend, JobOptions, JobRef, Lease } from '../../types.js';
import type { RedisClient } from './client.js';
import { decodeHash, encodeChange, readList } from './decode.js';
import { type QueueScript, queueScripts, rateLimitScript, runScript } from './scripts.js';
import { createSubscriber } from './subscriber.js';

export interface RedisBackendOptions {
  client: RedisClient;
  /** Starts every key. `kiq` if left out. */
  prefix?: string;
  /** Whether a new job wakes idle workers. This opens a second connection. `true` if left out. */
  wakeUp?: boolean;
}

type Ending = { state: 'completed'; result: unknown } | { state: 'failed'; error: string };

/** Keeps jobs in Redis or Valkey, on one server or a cluster. */
export function redisBackend(options: RedisBackendOptions): Backend {
  const { client, prefix = 'kiq' } = options;
  const subscribe = createSubscriber(client);
  const remoteBell = createRemoteBell({
    subscribe: ({ queue, onMessage }) => subscribe({ channel: `${keysOf(queue)}wake`, onMessage }),
  });
  const { watch } = options.wakeUp === false ? createBell() : remoteBell;

  function keysOf(queue: string): string {
    return `${prefix}:${hashTag(queue)}:`;
  }

  function wakeChannel(queue: string): string {
    return options.wakeUp === false ? '' : `${keysOf(queue)}wake`;
  }

  function run(name: QueueScript, queue: string, values: (string | number)[]): Promise<unknown> {
    return runScript({ client, script: queueScripts[name], key: keysOf(queue), values });
  }

  async function succeeds(name: QueueScript, queue: string, values: (string | number)[]): Promise<boolean> {
    return Number(await run(name, queue, values)) === 1;
  }

  function finish(args: { ref: JobRef; token: string; opts: JobOptions; ending: Ending }): Promise<boolean> {
    const { ref, token, opts, ending } = args;
    const { state } = ending;
    const finishedAt = Date.now();
    const expiresAt = Math.min(expiryOf({ opts, state, finishedAt }), Number.MAX_SAFE_INTEGER);
    const outcome =
      ending.state === 'completed'
        ? ['result', JSON.stringify(ending.result ?? null)]
        : ['error', ending.error];
    const retention = [expiresAt, keepCountOf({ opts, state }) ?? ''];
    return succeeds('finish', ref.queue, [ref.id, token, state, finishedAt, ...retention, ...outcome]);
  }

  async function claim(args: { queue: string; max: number; leaseMs: number }): Promise<Lease[]> {
    const { queue, max, leaseMs } = args;
    const token = randomUUID();
    const now = Date.now();
    const leases: Lease[] = [];
    const corrupt: Promise<boolean>[] = [];
    for (const claimed of readList(await run('claim', queue, [now, now + leaseMs, max, token]))) {
      const [id, stalled, hash] = readList(claimed);
      try {
        leases.push({ job: decodeHash(hash), token, stalled: Number(stalled) === 1 });
      } catch (error) {
        const ref = { queue, id: String(id) };
        corrupt.push(finish({ ref, token, opts: {}, ending: { state: 'failed', error: String(error) } }));
      }
    }
    await Promise.allSettled(corrupt);
    return leases;
  }

  return {
    name: 'redis',
    capabilities: {
      priority: true,
      maxDelayMs: Number.POSITIVE_INFINITY,
      maxPayloadBytes: 64 * 1024 * 1024,
      keepCounts: true,
      deduplication: true,
      events: true,
    },

    async add(job) {
      const { id, queue, runAt, createdAt, opts } = job;
      const order = [runAt, createdAt, opts.priority ?? 0, Date.now()];
      const { deduplication } = opts;
      const dedupe = deduplication ? [deduplication.id] : [];
      if (deduplication?.ttlMs !== undefined) dedupe.push(String(Math.ceil(deduplication.ttlMs)));
      const values = [id, JSON.stringify(job), ...order, wakeChannel(queue), ...dedupe];
      const [created, holder] = readList(await run('add', queue, values));
      return { id: String(holder), created: Number(created) === 1 };
    },

    claim,

    extend: ({ lease: { job, token }, leaseMs }) =>
      succeeds('extend', job.queue, [job.id, token, Date.now() + leaseMs]),

    update: ({ lease: { job, token }, change }) =>
      succeeds('update', job.queue, [job.id, token, ...encodeChange(change)]),

    complete: ({ lease: { job, token }, result }) =>
      finish({ ref: job, token, opts: job.opts, ending: { state: 'completed', result } }),

    retry: ({ lease: { job, token }, error, runAt }) =>
      succeeds('retry', job.queue, [job.id, token, runAt, error, wakeChannel(job.queue)]),

    fail: ({ lease: { job, token }, error }) =>
      finish({ ref: job, token, opts: job.opts, ending: { state: 'failed', error } }),

    release: ({ lease: { job, token } }) =>
      succeeds('release', job.queue, [job.id, token, wakeChannel(job.queue)]),

    remove: ({ queue, id }) => succeeds('remove', queue, [id]),

    runNow: ({ queue, id }) => succeeds('runNow', queue, [id, Date.now(), wakeChannel(queue)]),

    async get({ queue, id }) {
      const hash = readList(await run('get', queue, [id, Date.now()]));
      return hash.length > 0 ? decodeHash(hash) : null;
    },

    async list({ queue, state, limit }) {
      const jobs = readList(await run('list', queue, [state, limit, Date.now()]));
      return jobs.flatMap((hash) => skipCorrupt(() => decodeHash(hash)));
    },

    async counts({ queue }) {
      const reply = readList(await run('counts', queue, [Date.now()])).map(Number);
      const [waiting = 0, delayed = 0, active = 0, completed = 0, failed = 0] = reply;
      return { waiting, delayed, active, completed, failed };
    },

    async rateLimit({ key, max, windowMs }) {
      const values = [max, Math.ceil(windowMs)];
      const limitKey = `${prefix}:limit:${hashTag(key)}`;
      return Number(await runScript({ client, script: rateLimitScript, key: limitKey, values }));
    },

    async setPaused({ queue, paused }) {
      if (paused) await client.sadd(`${prefix}:paused`, queue);
      else await client.srem(`${prefix}:paused`, queue);
    },

    pausedQueues: () => client.smembers(`${prefix}:paused`),

    async nextRunAt({ queue }) {
      return Number((await run('nextRunAt', queue, [])) ?? Number.POSITIVE_INFINITY);
    },

    watch,

    events: {
      async publish({ queue, message }) {
        await run('publish', queue, [`${keysOf(queue)}events`, message]);
      },
      subscribe: ({ queue, onMessage }) => subscribe({ channel: `${keysOf(queue)}events`, onMessage }),
    },

    async close() {},
  };
}

function hashTag(name: string): string {
  return `{${name.replace(/[%{}]/g, encodeURIComponent)}}`;
}

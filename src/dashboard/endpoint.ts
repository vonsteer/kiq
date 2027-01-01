import type { KiqUnsupportedError } from '../errors.js';
import type { JobRef } from '../types.js';
import { problem, type Reply } from './reply.js';

const MAX_ID_LENGTH = 1_000;

export type Endpoint = (query: URLSearchParams) => Promise<Reply>;
export type Endpoints = Record<string, Endpoint>;

/** Checks that `queue` in the query is one of the queues to show. */
export function forQueue(args: {
  queues: string[];
  run: (args: { queue: string; query: URLSearchParams }) => Promise<Reply>;
}): Endpoint {
  const { queues, run } = args;
  return async (query) => {
    const queue = queues.find((known) => known === query.get('queue'));
    if (!queue) return problem({ status: 404, error: 'unknown queue' });
    try {
      return await run({ queue, query });
    } catch (error) {
      if (isUnsupported(error)) return problem({ status: 409, error: error.message });
      throw error;
    }
  };
}

/** Checks `queue` and `id` in the query. */
export function forJob(args: { queues: string[]; run: (ref: JobRef) => Promise<Reply> }): Endpoint {
  const { queues, run } = args;
  return forQueue({
    queues,
    async run({ queue, query }) {
      const id = query.get('id');
      if (!id || id.length > MAX_ID_LENGTH) return problem({ status: 400, error: 'invalid id' });
      return run({ queue, id });
    },
  });
}

/** Checks the code, because the ESM and CJS builds each have their own error classes. */
export function isUnsupported(error: unknown): error is KiqUnsupportedError {
  return error instanceof Error && 'code' in error && error.code === 'KIQ_UNSUPPORTED';
}

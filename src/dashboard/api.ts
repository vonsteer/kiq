import type { IncomingMessage } from 'node:http';
import type { Kiq } from '../kiq.js';
import { createActions } from './actions.js';
import { createReads } from './reads.js';
import { problem, type Reply, wrongMethod } from './reply.js';
import { isFromPage, type Target } from './request.js';

/** Answers the requests that the page makes. */
export function createApi(args: {
  kiq: Kiq;
  queues: string[];
  allowActions?: boolean;
  showData?: boolean;
}): (request: Target & { req: IncomingMessage }) => Promise<Reply> {
  const { kiq, queues, allowActions = false, showData = false } = args;
  const reads = createReads({ kiq, queues, allowActions, showData });
  const actions = createActions({ kiq, queues });

  function refuseAction(req: IncomingMessage): Reply | undefined {
    if (req.method !== 'POST') return wrongMethod('POST');
    if (!allowActions) return problem({ status: 403, error: 'actions are off' });
    return isFromPage(req) ? undefined : problem({ status: 403, error: 'not sent by the dashboard' });
  }

  return async ({ req, path, search }) => {
    const query = new URLSearchParams(search);
    const action = actions[path];
    if (action) return refuseAction(req) ?? action(query);
    const read = reads[path];
    if (!read) return problem({ status: 404, error: 'not found' });
    return req.method === 'GET' ? read(query) : wrongMethod('GET');
  };
}

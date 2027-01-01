import type { IncomingMessage, ServerResponse } from 'node:http';
import type { Kiq } from '../kiq.js';
import type { Logger } from '../task.js';
import { createApi } from './api.js';
import { createPage } from './page.js';
import { problem, type Reply, wrongMethod } from './reply.js';
import { locate, slashRedirect } from './request.js';

export interface DashboardOptions {
  kiq: Kiq;
  /** The queues to show. Requests for any other queue are refused. */
  queues: string[];
  /** Called on every request. Only `true` lets it through. */
  authorize(req: IncomingMessage): boolean | Promise<boolean>;
  /** The public path of the dashboard, for servers without a router that removes it from `req.url`. */
  basePath?: string;
  /** Lets users pause, resume, run now and cancel. False by default. */
  allowActions?: boolean;
  /** Sends payloads, progress, results and meta to the browser. False by default. */
  showData?: boolean;
  /** Gets the errors that the browser doesn't see. `console` if left out. */
  logger?: Logger;
}

export type Dashboard = (req: IncomingMessage, res: ServerResponse) => Promise<void>;

/** Creates a request listener that serves a web page to follow and manage queues. */
export function createDashboard(options: DashboardOptions): Dashboard {
  const { basePath, logger = console } = options;
  const page = createPage();
  const api = createApi(options);

  async function isAuthorized(req: IncomingMessage): Promise<boolean> {
    try {
      return (await options.authorize(req)) === true;
    } catch (error) {
      logger.error('kiq dashboard authorize error', error);
      return false;
    }
  }

  async function answer(req: IncomingMessage): Promise<Reply> {
    if (!(await isAuthorized(req))) return problem({ status: 401, error: 'unauthorized' });
    const target = locate({ req, basePath });
    if (!target) return problem({ status: 404, error: 'not found' });
    if (target.path !== '' && target.path !== '/') return api({ req, ...target });
    if (req.method !== 'GET') return wrongMethod('GET');
    return slashRedirect(target) ?? page.reply;
  }

  return async (req, res) => {
    const { status, headers, body } = await answer(req).catch((error: unknown) => {
      logger.error('kiq dashboard error', error);
      return problem({ status: 500, error: 'internal error' });
    });
    res.writeHead(status, {
      'Content-Security-Policy': page.contentSecurityPolicy,
      'X-Content-Type-Options': 'nosniff',
      'Cache-Control': 'no-store',
      'Referrer-Policy': 'no-referrer',
      ...headers,
    });
    res.end(body);
  };
}

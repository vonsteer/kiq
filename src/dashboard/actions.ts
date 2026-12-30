import type { Kiq } from '../kiq.js';
import { type Endpoints, forJob, forQueue } from './endpoint.js';
import { json } from './reply.js';

export function createActions({ kiq, queues }: { kiq: Kiq; queues: string[] }): Endpoints {
  return {
    '/api/pause': forQueue({
      queues,
      async run({ queue }) {
        await kiq.pause({ queue });
        return json({ done: true });
      },
    }),
    '/api/resume': forQueue({
      queues,
      async run({ queue }) {
        await kiq.resume({ queue });
        return json({ done: true });
      },
    }),
    '/api/run': forJob({ queues, run: async (ref) => json({ done: await kiq.handle(ref).runNow() }) }),
    '/api/cancel': forJob({ queues, run: async (ref) => json({ done: await kiq.handle(ref).cancel() }) }),
  };
}

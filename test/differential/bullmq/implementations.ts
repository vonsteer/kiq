import { randomUUID } from 'node:crypto';
import type { ConnectionOptions } from 'bullmq';
import { Redis } from 'ioredis';
import { trustTaskType } from '../../../src/codec.js';
import { redisUrl } from '../../env.js';
import { type BackendOpener, openRedis, removeKeys, startProcess } from '../backends.js';

export type Library = Pick<
  typeof import('bullmq'),
  'FlowProducer' | 'Queue' | 'QueueEvents' | 'Worker' | 'UnrecoverableError'
>;

/** The options that connect one queue or worker, and a way to cut it off as if its process died. */
export interface Process {
  options: { connection: ConnectionOptions; prefix?: string };
  kill(): void;
}

export interface Implementation {
  load(): Promise<Library>;
  open(queue: string): Promise<{ startProcess(): Process; close(): Promise<void> }>;
}

const real: Implementation = {
  load: () => import('bullmq'),
  async open() {
    const prefix = `diff-${randomUUID()}`;
    const clients: Redis[] = [];
    return {
      startProcess() {
        const connection = new Redis(redisUrl, { maxRetriesPerRequest: null });
        clients.push(connection);
        return { options: { connection, prefix }, kill: () => connection.disconnect() };
      },
      async close() {
        for (const client of clients) client.disconnect();
        await removeKeys(prefix);
      },
    };
  },
};

export function kiqOn(openBackend: BackendOpener): Implementation {
  return {
    load: async () => trustTaskType<Library>(await import('@vonsteer/kiq/bullmq')),
    async open(queue) {
      const { backend, close } = await openBackend(queue);
      return {
        startProcess() {
          const { kiq, kill } = startProcess(backend);
          return { options: trustTaskType<Process['options']>({ kiq }), kill };
        },
        close,
      };
    },
  };
}

export const implementations: { real: Implementation; kiq: Implementation } = {
  real,
  kiq: kiqOn(openRedis),
};

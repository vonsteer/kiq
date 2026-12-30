import { randomUUID } from 'node:crypto';
import type { Queue, QueueOptions } from 'bull';
import { trustTaskType } from '../../../src/codec.js';
import { redisUrl } from '../../env.js';
import { openRedis, removeKeys, startProcess } from '../backends.js';

export type Library = typeof import('bull');

/** The options that connect one queue, and a way to cut it off as if its process died. */
export interface Process {
  options: Pick<QueueOptions, 'redis' | 'prefix'>;
  kill(queue: Queue): void;
}

export interface Implementation {
  load(): Promise<Library>;
  open(): Promise<{ startProcess(): Process; close(): Promise<void> }>;
}

const real: Implementation = {
  load: async () => (await import('bull')).default,
  async open() {
    const prefix = `diff-${randomUUID()}`;
    return {
      startProcess: () => ({
        options: { redis: redisUrl, prefix },
        kill: ({ client }) => client.disconnect(),
      }),
      close: () => removeKeys(prefix),
    };
  },
};

const kiq: Implementation = {
  load: async () => trustTaskType<Library>((await import('@vonsteer/kiq/bull')).default),
  async open() {
    const { backend, close } = await openRedis();
    return {
      startProcess() {
        const { kiq, kill } = startProcess(backend);
        return { options: trustTaskType<Process['options']>({ kiq }), kill };
      },
      close,
    };
  },
};

export const implementations: { real: Implementation; kiq: Implementation } = { real, kiq };

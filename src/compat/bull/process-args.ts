import type { Job } from './job.js';
import type { DoneCallback, ProcessArgs, ProcessFunction } from './types.js';
import { unsupported } from './unsupported.js';

export const DEFAULT_JOB_NAME = '__default__';

export function parseProcessArgs<T>(args: ProcessArgs<T>): {
  name: string;
  concurrency: number;
  handler: ProcessFunction<T>;
} {
  const [first] = args;
  const handler: unknown = args.at(-1);
  if (typeof handler === 'string') throw unsupported('a sandboxed processor file');
  if (!isProcessFunction<T>(handler)) throw new Error('Cannot set an undefined handler');
  const single = typeof first === 'number' ? first : 1;
  return {
    name: typeof first === 'string' ? first : DEFAULT_JOB_NAME,
    concurrency: args.length === 3 ? args[1] : single,
    handler,
  };
}

/** Runs `(job, done)` handlers until they call `done`, and other handlers until their promise settles. */
export function callHandler<T>(handler: ProcessFunction<T>, job: Job<T>): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const done: DoneCallback = (error, value) => (error ? reject(error) : resolve(value));
    const returned = handler.call(job.queue, job, done);
    if (handler.length < 2) resolve(returned);
  });
}

function isProcessFunction<T>(value: unknown): value is ProcessFunction<T> {
  return typeof value === 'function';
}

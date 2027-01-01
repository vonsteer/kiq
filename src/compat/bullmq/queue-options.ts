import type { Kiq } from '../../kiq.js';
import type { DefaultJobOptions } from './job-options.js';

export interface QueueOptions {
  kiq: Kiq;
  defaultJobOptions?: DefaultJobOptions;
  /** Has no effect. */
  prefix?: string;
  /** Has no effect. */
  skipVersionCheck?: boolean;
}

/** What a job needs from the queue or worker it came from. */
export interface JobSource {
  readonly name: string;
  readonly opts: { readonly kiq: Kiq };
}

type GivenOptions = { kiq?: Kiq; connection?: unknown } | undefined;

/** Checks what `Queue` and `Worker` have in common: a valid name, and a kiq in place of a connection. */
export function assertNameAndKiq(name: string, opts: GivenOptions): void {
  if (!name) throw new Error('Queue name must be provided');
  if (name.includes(':')) throw new Error('Queue name cannot contain :');
  assertKiq(opts);
}

export function assertKiq(opts: GivenOptions): void {
  if (!opts?.kiq || opts.connection !== undefined) {
    throw new Error(
      '@vonsteer/kiq/bullmq has no connection option, pass { kiq: createKiq({ backend }) } instead',
    );
  }
}

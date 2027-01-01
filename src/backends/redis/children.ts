import { parseJson } from '../../codec.js';
import type { ChildStore, JobRecord } from '../../types.js';
import { readList, toMap } from './decode.js';
import type { QueueScript } from './scripts.js';

/** Keeps results in a hash next to the hash of the parent. A child without a result has an empty text. */
export function createRedisChildren(args: {
  run(name: QueueScript, queue: string, values: string[]): Promise<unknown>;
  fail(args: { job: JobRecord; child: string; error: string }): Promise<boolean>;
}): ChildStore {
  const { run, fail } = args;
  return {
    async record({ parent, child, result }) {
      await run('recordChild', parent.queue, [parent.id, child, JSON.stringify(result)]);
    },
    failParent: ({ parent, child, error }) => fail({ job: parent, child, error }),
    async results({ queue, id }) {
      const stored = toMap(readList(await run('childResults', queue, [id])));
      const done = [...stored].filter(([, result]) => result !== '');
      return new Map(done.map(([child, result]) => [String(child), parseJson(result)]));
    },
  };
}

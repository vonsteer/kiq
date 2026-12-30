import { sleep } from '../../timers.js';
import type { Lane, Want } from './lane.js';

/** The FIFO queues of a kiq queue: one per priority level, the most urgent first. */
export interface Levels {
  has(queue: string): boolean;
  urlOf(job: { queue: string; priority: number }): string;
  urlsOf(queue: string): string[];
}

export function createLevels(args: {
  jobsUrl: (queue: string, level: number) => string;
  priorities?: Record<string, readonly number[]> | undefined;
}): Levels {
  const { jobsUrl } = args;
  const priorities = new Map(Object.entries(args.priorities ?? {}));
  const boundsOf = (queue: string): readonly number[] => priorities.get(queue) ?? [];

  function urlsOf(queue: string): string[] {
    return [0, ...boundsOf(queue)].map((_, level) => jobsUrl(queue, level));
  }

  for (const queue of priorities.keys()) {
    const urls = urlsOf(queue);
    if (new Set(urls).size < urls.length) {
      throw new TypeError(`jobsUrl must return a different URL for each priority level of queue ${queue}`);
    }
  }

  return {
    has: (queue) => priorities.has(queue),
    urlOf: ({ queue, priority }) =>
      jobsUrl(queue, boundsOf(queue).filter((bound) => priority > bound).length),
    urlsOf,
  };
}

/** Receives on each lane once the ones before it had time to answer, until the returned function is called. */
export function receiveInOrder({ lanes, want }: { lanes: Lane[]; want: Want }): () => void {
  const stopped = new AbortController();
  const stops: (() => void)[] = [];

  async function start(): Promise<void> {
    for (const lane of lanes) {
      if (stopped.signal.aborted) return;
      stops.push(lane.receiveFor(want));
      await sleep(lane.answersWithinMs(), stopped.signal);
    }
  }

  void start();
  return () => {
    stopped.abort();
    for (const stop of stops) stop();
  };
}

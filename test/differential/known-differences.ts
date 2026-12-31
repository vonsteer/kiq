import { isDeepStrictEqual } from 'node:util';
import type { Difference } from './trace.js';

export type Comparison = 'bullmq' | 'bull' | 'postgres' | 'sqs';

/** A way in which kiq behaves differently on purpose. */
export interface KnownDifference {
  name: string;
  comparisons: Comparison[];
  scenarios: string[];
  reason: string;
  explains(difference: Difference): boolean;
}

export const knownDifferences: KnownDifference[] = [
  {
    name: 'a stalled job moves when its lease ends',
    comparisons: ['bullmq', 'bull'],
    scenarios: ['stalled job of a killed worker'],
    reason:
      'Bull and BullMQ mark a job in one stalled check and move it in a later one. In kiq any worker can claim it once the lease runs out, so there is no stalledInterval. Bull reads the job again before it emits stalled, so that can come after the next active. In kiq it always comes before.',
    explains: (difference) =>
      difference.path === 'times.takeover'
        ? isStalledTakeover(difference.expected) && isAbout(difference.actual, 1_500)
        : difference.path === 'events' && onlyStalledMoved(difference),
  },
  {
    name: 'a forced close releases the job at once',
    comparisons: ['bullmq', 'bull'],
    scenarios: ['forced close'],
    reason:
      'Bull and BullMQ leave the lock to expire, and then report the job as stalled. kiq gives the lease back on close, so a deploy does not hold jobs up.',
    explains: ({ path, expected, actual }) =>
      path === 'times.takeover'
        ? isStalledTakeover(expected) && isAbout(actual, 0)
        : path === 'events' && isDeepStrictEqual(withoutStalled(expected), actual),
  },
  {
    name: 'a retry by hand starts the attempts over',
    comparisons: ['bullmq', 'bull'],
    scenarios: ['retry and promote by hand'],
    reason:
      'Bull and BullMQ keep attemptsMade, so the job gets one more attempt, whatever its attempts option says. kiq counts from 0, like resetAttemptsMade in BullMQ, so the job gets all its attempts again.',
    explains: ({ path, expected, actual }) =>
      path === 'jobs.failed.attemptsMade'
        ? Number(expected) - Number(actual) === 2
        : path === 'events' && isDeepStrictEqual(withoutAttempts(expected), withoutAttempts(actual)),
  },
  {
    name: 'a scheduler with every first runs at the next slot',
    comparisons: ['bullmq'],
    scenarios: ['repeat every 500 ms with 2 workers'],
    reason:
      'BullMQ runs the first job at once. kiq runs only at multiples of every, because the time of the slot is the id that keeps several processes from adding it twice.',
    explains: ({ path, expected, actual }) =>
      path === 'times.first run' && isAbout(expected, 0) && isAbout(actual, 500),
  },
  {
    name: 'a scheduler belongs to a process',
    comparisons: ['bullmq'],
    scenarios: ['repeat every 500 ms with 2 workers'],
    reason:
      'BullMQ stores schedulers in Redis, so the first removal removes it for everyone. kiq stores none, so removeJobScheduler tells whether this process had it, and each process removes its own.',
    explains: ({ path, expected, actual }) =>
      path === 'observed.removed in each process' &&
      isDeepStrictEqual({ expected, actual }, { expected: [true, false], actual: [true, true] }),
  },
  {
    name: 'a parent fails when a child fails',
    comparisons: ['bullmq'],
    scenarios: ['flow with a child that fails'],
    reason:
      'BullMQ leaves the parent waiting for good, unless the child has failParentOnFailure. kiq always fails it, so a flow never hangs, and runs it if the child succeeds later.',
    explains: ({ path, expected, actual }) =>
      path === 'jobs.parent.failedReason'
        ? actual === 'child bad of queue q failed: boom'
        : (path === 'jobs.parent.state' && expected === 'waiting-children' && actual === 'failed') ||
          (path === 'counts.failed' && actual === 2) ||
          (path === 'counts.waiting-children' && actual === 0),
  },
  {
    name: 'jobs that wait for children count as delayed',
    comparisons: ['bullmq'],
    scenarios: ['flow with children and grandchildren'],
    reason:
      'A job that waits for its children is a delayed job in kiq. To count it apart, kiq would have to read every delayed job. getState and getWaitingChildren do tell them apart.',
    explains: ({ path, expected, actual }) =>
      (path === 'observed.counts at first.delayed' && Number(actual) - Number(expected) === 2) ||
      (path === 'observed.counts at first.waiting-children' && expected === 2 && actual === 0),
  },
  {
    name: 'jobs over the rate limit start together in the next window',
    comparisons: ['bull'],
    scenarios: ['rate limit of 4 jobs per second'],
    reason:
      'Bull delays each job over the limit by its share of the window plus 10%. kiq has one fixed window for the queue, as BullMQ does. Neither starts more than 4 jobs in a window.',
    explains({ path, expected, actual }) {
      const index = Number(/^times\.job (\d)$/.exec(path)?.[1]);
      return isAbout(actual, Math.floor(index / 4) * 1_000) && Number(expected) > Number(actual);
    },
  },
  {
    name: 'jobs over the rate limit go to the back of the queue',
    comparisons: ['sqs'],
    scenarios: ['rate limit of 4 jobs per second'],
    reason:
      'A job over the limit is sent again, so jobs that waited behind it can start first. Each window is counted in a DynamoDB item keyed by the time it starts. The scenario starts 400 ms into a second, so the first window is 600 ms.',
    explains: ({ path, expected, actual }) =>
      path.startsWith('times.job ')
        ? [0, 600, 1_600].some((ms) => isAbout(actual, ms))
        : ['starts', 'events'].includes(path) && isDeepStrictEqual(sorted(expected), sorted(actual)),
  },
  {
    name: 'a count of finished jobs has no effect on SQS',
    comparisons: ['sqs'],
    scenarios: ['removeOnComplete and removeOnFail as a count'],
    reason:
      'DynamoDB cannot delete the oldest jobs in the write that finishes one, so SQS keeps finished jobs by age only.',
    explains: ({ path, actual }) =>
      /^jobs\.(good [12]|bad 1)\./.test(path) ||
      (path === 'counts.completed' && actual === 4) ||
      (path === 'counts.failed' && actual === 2),
  },
  {
    name: 'SQS has no events',
    comparisons: ['sqs'],
    scenarios: ['events in another process'],
    reason: 'SQS gives each message to one receiver, so it cannot tell every process about a job.',
    explains: ({ path, actual }) =>
      path === 'refused' ? actual === 'events is not supported by the sqs backend' : actual === undefined,
  },
  {
    name: 'leases last whole seconds',
    comparisons: ['sqs'],
    scenarios: ['stalled job of a killed worker'],
    reason: 'SQS hides a message for whole seconds, so a lease of 1,500 ms ends after 2 s.',
    explains: ({ path, actual }) => path === 'times.takeover' && isAbout(actual, 2_000),
  },
];

/** Splits off what no entry explains, and names the entries that explain nothing in their scenario. */
export function checkDifferences(args: {
  known: readonly KnownDifference[];
  comparison: Comparison;
  scenario: string;
  differences: Difference[];
}): { unexplained: Difference[]; unused: string[] } {
  const { comparison, scenario, differences } = args;
  const known = args.known.filter(
    ({ comparisons, scenarios }) => comparisons.includes(comparison) && scenarios.includes(scenario),
  );
  return {
    unexplained: differences.filter((difference) => !known.some((entry) => entry.explains(difference))),
    unused: known.filter((entry) => !differences.some(entry.explains)).map(({ name }) => name),
  };
}

/** The scenarios that entries name but that don't exist. */
export function missingScenarios(args: {
  comparisons: Comparison[];
  scenarios: readonly { name: string }[];
}): string[] {
  const names = new Set(args.scenarios.map(({ name }) => name));
  return knownDifferences
    .filter(({ comparisons }) => comparisons.some((comparison) => args.comparisons.includes(comparison)))
    .flatMap(({ scenarios }) => scenarios)
    .filter((scenario) => !names.has(scenario));
}

function isAbout(value: unknown, ms: number): boolean {
  return typeof value === 'number' && Math.abs(value - ms) <= 250;
}

/** With a stalledInterval of 1 s. A check is skipped when it comes just before the last one's key expires. */
function isStalledTakeover(value: unknown): boolean {
  return isAbout(value, 2_000) || isAbout(value, 3_000);
}

function onlyStalledMoved({ expected, actual }: Difference): boolean {
  return (
    Array.isArray(expected) &&
    Array.isArray(actual) &&
    expected.length === actual.length &&
    isDeepStrictEqual(withoutStalled(expected), withoutStalled(actual))
  );
}

function withoutStalled(events: unknown): unknown {
  return Array.isArray(events) ? events.filter((event) => !String(event).startsWith('stalled ')) : events;
}

function withoutAttempts(events: unknown): unknown {
  return Array.isArray(events) ? events.map((event) => String(event).replace(/"made":\d/, '')) : events;
}

function sorted(values: unknown): unknown {
  return Array.isArray(values) ? values.toSorted() : values;
}

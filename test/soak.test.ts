import { type ChildProcess, fork } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { createKiq, type Kiq } from '@vonsteer/kiq';
import { expect, it, vi } from 'vitest';
import { type Kind, soakBackend } from './soak/backends.ts';

/** Fewer on DynamoDB, because the emulator reads the whole table for every query. */
const JOBS: Record<Kind, number> = { postgres: 10_000, sqs: 2_000 };
const SENDERS = 50;

async function sendJobs(args: { kiq: Kiq; queue: string; count: number }): Promise<void> {
  const { kiq, queue, count } = args;
  const ids = Array.from({ length: count }, (_, index) => index).values();
  const send = async (): Promise<void> => {
    for (const id of ids) {
      const opts = { jobId: String(id), attempts: 2, backoff: { type: 'fixed', delay: 100 } } as const;
      await kiq.add({ queue, name: 'work', data: { id }, opts });
    }
  };
  await Promise.all(Array.from({ length: SENDERS }, send));
}

function startWorker(args: { kind: Kind; name: string; onMessage: (message: object) => void }): ChildProcess {
  const script = fileURLToPath(new URL('soak/worker.ts', import.meta.url));
  const child = fork(script, [args.kind, args.name], { execArgv: [] });
  return child.on('message', (message) => {
    if (typeof message === 'object') args.onMessage(message);
  });
}

it.each<Kind>(['postgres', 'sqs'])('finishes every job once on %s when a worker is killed', async (kind) => {
  const count = JOBS[kind];
  const name = `soak_${Date.now()}`;
  const { backend, setUp, tearDown } = soakBackend({ kind, name });
  await setUp();
  const kiq = createKiq({ backend });
  const completed: unknown[] = [];
  const errors: unknown[] = [];
  const onMessage = (message: object): void => {
    if ('completed' in message) completed.push(message.completed);
    if ('error' in message) errors.push(message.error);
    if (completed.length === count / 5) workers[0]?.kill('SIGKILL');
  };
  const workers = Array.from({ length: 4 }, () => startWorker({ kind, name, onMessage }));
  try {
    await sendJobs({ kiq, queue: name, count });
    await vi.waitFor(
      async () => {
        const counts = await kiq.counts({ queue: name });
        expect(counts.completed + counts.failed).toBe(count);
      },
      { timeout: 280_000, interval: 1_000 },
    );
    expect(await kiq.counts({ queue: name })).toMatchObject({ waiting: 0, delayed: 0, active: 0 });
    expect(workers[0]?.signalCode).toBe('SIGKILL');
    expect(new Set(completed).size).toBe(completed.length);
    expect(errors).toEqual([]);
  } finally {
    for (const worker of workers) worker.kill('SIGKILL');
    await tearDown();
  }
});

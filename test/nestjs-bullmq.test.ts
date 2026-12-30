import 'reflect-metadata';
import { Inject, type Provider, Scope } from '@nestjs/common';
import { REQUEST } from '@nestjs/core';
import { Test, type TestingModule } from '@nestjs/testing';
import type { Job, Queue } from '@vonsteer/kiq/bullmq';
import {
  BullModule,
  getQueueToken,
  InjectQueue,
  OnWorkerEvent,
  Processor,
  WorkerHost,
} from '@vonsteer/kiq/nestjs/bullmq';
import { expect, it, vi } from 'vitest';
import { testKiq } from './helpers.js';

const seen: string[] = [];
let release = (): void => {};

@Processor('mail', { concurrency: 3 })
class MailProcessor extends WorkerHost {
  async process(job: Job<string>): Promise<string> {
    if (job.name === 'invoice') throw new Error('no printer');
    if (job.name === 'slow') await new Promise<void>((resolve) => (release = resolve));
    return `sent ${job.data} at ${this.worker.concurrency}`;
  }

  @OnWorkerEvent('completed')
  completed(job: Job, result: string): void {
    seen.push(`${job.name} ${result}`);
  }

  @OnWorkerEvent('failed')
  failed(job: Job, error: Error): void {
    seen.push(`${job.name} ${error.message}`);
  }
}

@Processor({ name: 'scoped', scope: Scope.REQUEST })
class ScopedProcessor extends WorkerHost {
  readonly #request: Job;

  constructor(@Inject(REQUEST) request: Job) {
    super();
    this.#request = request;
  }

  async process(job: Job): Promise<void> {
    seen.push(`${this.#request === job} on ${this.worker.name}`);
  }
}

@Processor('mail')
class NotAHost {}

class Sender {
  readonly queue: Queue;

  constructor(@InjectQueue('mail') queue: Queue) {
    this.queue = queue;
  }
}

async function start(providers: Provider[], kiq = testKiq()): Promise<TestingModule> {
  seen.length = 0;
  const app = await Test.createTestingModule({
    imports: [BullModule.forRoot({ kiq }), BullModule.registerQueue({ name: 'mail' })],
    providers,
  }).compile();
  return app.init();
}

it('runs a WorkerHost and its listeners', async () => {
  const app = await start([MailProcessor, Sender]);
  const { queue } = app.get(Sender);
  await queue.add('welcome', 'ada');
  await queue.add('invoice', '');
  await vi.waitFor(() => expect(seen).toHaveLength(2));
  expect(seen.sort()).toEqual(['invoice no printer', 'welcome sent ada at 3']);
  await app.close();
});

it('runs a request-scoped processor on a queue only forRoot knows', async () => {
  const kiq = testKiq();
  const app = await start([ScopedProcessor], kiq);
  const { Queue: PlainQueue } = await import('@vonsteer/kiq/bullmq');
  await new PlainQueue('scoped', { kiq }).add('job', '');
  await vi.waitFor(() => expect(seen).toEqual(['true on scoped']));
  await app.close();
});

it('waits for running jobs when the app closes', async () => {
  const app = await start([MailProcessor]);
  await app.get<Queue>(getQueueToken('mail')).add('slow', 'ada');
  await vi.waitFor(async () => {
    expect(await app.get<Queue>(getQueueToken('mail')).getJobCounts('active')).toEqual({ active: 1 });
  });
  const closing = app.close();
  setTimeout(() => release(), 50);
  await closing;
  expect(seen).toEqual(['slow sent ada at 3']);
});

it('refuses a processor that is not a WorkerHost', async () => {
  await expect(start([NotAHost])).rejects.toThrow('NotAHost has to extend WorkerHost');
});

it('refuses to give a worker before the app has started', () => {
  expect(() => new MailProcessor().worker).toThrow('not yet been initialized');
});

it('uses the shared options that belong to the configKey', async () => {
  const [plain, first, second] = [testKiq(), testKiq(), testKiq()];
  const app = await Test.createTestingModule({
    imports: [
      BullModule.forRootAsync({ useFactory: () => ({ kiq: plain }) }),
      BullModule.forRoot('first', { kiq: first }),
      BullModule.forRootAsync('second', { useFactory: () => ({ kiq: second }) }),
      BullModule.registerQueue(
        { name: 'a', configKey: 'first' },
        { name: 'b', configKey: 'second' },
        { name: 'c' },
      ),
    ],
  }).compile();
  const kiqs = ['a', 'b', 'c'].map((name) => app.get<Queue>(getQueueToken(name)).opts.kiq);
  expect(kiqs.map((kiq) => [plain, first, second].indexOf(kiq))).toEqual([1, 2, 0]);
  await app.close();
});

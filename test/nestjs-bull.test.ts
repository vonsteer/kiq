import 'reflect-metadata';
import { type DynamicModule, Inject, Module, Scope } from '@nestjs/common';
import { REQUEST } from '@nestjs/core';
import { Test, type TestingModule } from '@nestjs/testing';
import type { Job, Queue } from '@vonsteer/kiq/bull';
import {
  BullModule,
  getQueueToken,
  InjectQueue,
  OnGlobalQueueCompleted,
  OnQueueCompleted,
  OnQueueError,
  OnQueueFailed,
  OnQueueWaiting,
  Process,
  Processor,
} from '@vonsteer/kiq/nestjs/bull';
import { expect, it, vi } from 'vitest';
import { testKiq } from './helpers.js';

const seen: string[] = [];

@Processor('mail')
class MailProcessor {
  readonly prefix = 'sent';

  @Process('welcome')
  async welcome(job: Job<string>): Promise<string> {
    return `${this.prefix} ${job.data}`;
  }

  @Process({ name: 'invoice', concurrency: 2 })
  async invoice(): Promise<void> {
    throw new Error('no printer');
  }

  @OnQueueCompleted()
  completed(job: Job, result: string): void {
    seen.push(`${this.prefix}: ${job.name} ${result}`);
  }

  @OnQueueFailed({ name: 'invoice' })
  failed(job: Job, error: Error): void {
    seen.push(`${job.name} ${error.message}`);
  }

  @OnQueueFailed({ name: 'welcome' })
  otherFailed(): void {
    seen.push('wrong listener');
  }
}

@Processor({ name: 'scoped', scope: Scope.REQUEST })
class ScopedProcessor {
  readonly #request: Job;

  constructor(@Inject(REQUEST) request: Job) {
    this.#request = request;
  }

  @Process()
  async run(job: Job): Promise<boolean> {
    return this.#request === job;
  }
}

@Processor({ name: 'scoped', scope: Scope.REQUEST })
class ScopedListener {
  @OnQueueFailed()
  failed(): void {}
}

@Processor()
class DefaultProcessor {
  @OnQueueWaiting({ name: 'wanted' })
  waiting(job: Job): void {
    seen.push(`${job.name} waits`);
  }

  @OnQueueError()
  error(error: Error): void {
    seen.push(error.message);
  }

  @Process({ concurrency: 1.5 })
  async run(): Promise<void> {
    this.unused();
  }

  unused(): void {}
}

@Processor()
class GlobalListener {
  @OnGlobalQueueCompleted({ name: 'wanted' })
  completed(job: Job): void {
    seen.push(`${job.name} completed somewhere`);
  }
}

class Sender {
  readonly queue: Queue;

  constructor(@InjectQueue('mail') queue: Queue) {
    this.queue = queue;
  }
}

@Module({ imports: [BullModule.registerQueue({ name: 'mail' })], providers: [Sender], exports: [Sender] })
class MailModule {}

function start(imports: (DynamicModule | typeof MailModule)[], providers: DynamicModule['providers'] = []) {
  return Test.createTestingModule({ imports, providers }).compile();
}

async function finished(app: TestingModule, queue: string, data?: unknown): Promise<unknown> {
  const job = await app.get<Queue>(getQueueToken(queue), { strict: false }).add(data);
  return job.finished();
}

it('runs named processors and their listeners', async () => {
  const app = await start([BullModule.forRoot({ kiq: testKiq() }), MailModule], [MailProcessor]);
  await app.init();
  const { queue } = app.get(Sender, { strict: false });
  await queue.add('welcome', 'ada');
  await queue.add('invoice', {});
  await vi.waitFor(() => expect(seen).toHaveLength(2));
  expect(seen.sort()).toEqual(['invoice no printer', 'sent: welcome sent ada']);
  await app.close();
});

it('gives every job its own instance of a request-scoped processor', async () => {
  const forRoot = BullModule.forRootAsync({ inject: [], useFactory: async () => ({ kiq: testKiq() }) });
  const app = await start([forRoot, BullModule.registerQueue({ name: 'scoped' })], [ScopedProcessor]);
  await app.init();
  expect(await finished(app, 'scoped')).toBe(true);
  await app.close();
});

it('refuses listeners on a request-scoped processor', async () => {
  const forRoot = BullModule.forRoot({ kiq: testKiq() });
  const app = await start([forRoot, BullModule.registerQueue({ name: 'scoped' })], [ScopedListener]);
  await expect(app.init()).rejects.toThrow('request-scoped');
});

it('starts one consumer per processor when several modules register queues', async () => {
  const kiq = testKiq();
  const worker = vi.spyOn(kiq, 'worker');
  const other = BullModule.registerQueue({ name: 'other' }, { name: 'third' });
  const app = await start([BullModule.forRoot({ kiq }), MailModule, other], [MailProcessor]);
  await app.init();
  expect(worker).toHaveBeenCalledTimes(2);
  await app.close();
});

it('refuses Redis options and missing options', async () => {
  const redis = Object.assign({ kiq: testKiq() }, { redis: { host: 'localhost' } });
  await expect(start([BullModule.forRoot(redis), MailModule])).rejects.toThrow('redis');
  await expect(start([MailModule])).rejects.toThrow('kiq');
});

it('listens to events of the default queue, and reports a processor that cannot start once', async () => {
  seen.length = 0;
  const app = await start(
    [BullModule.forRoot({ kiq: testKiq() }), BullModule.registerQueue({})],
    [DefaultProcessor],
  );
  await app.init();
  const queue = app.get<Queue>(getQueueToken());
  await queue.add('other', {});
  await queue.add('wanted', {});
  await vi.waitFor(() => expect(seen).toEqual(['Cannot set Float as concurrency', 'wanted waits']));
  await app.close();
});

it('listens to global events', async () => {
  seen.length = 0;
  const kiq = testKiq({ events: true });
  const app = await start([BullModule.forRoot({ kiq }), BullModule.registerQueue({})], [GlobalListener]);
  await app.init();
  const queue = app.get<Queue>(getQueueToken());
  void queue.process('*', async () => {});
  await queue.add('other', {});
  await queue.add('wanted', {});
  await vi.waitFor(() => expect(seen).toEqual(['wanted completed somewhere']));
  await app.close();
});

it('uses the shared options that belong to the configKey', async () => {
  const [plain, first, second] = [testKiq(), testKiq(), testKiq()];
  const app = await start([
    BullModule.forRoot({ kiq: plain }),
    BullModule.forRoot('first', { kiq: first }),
    BullModule.forRootAsync('second', { useFactory: () => ({ kiq: second }) }),
    BullModule.registerQueue({ name: 'a' }, { name: 'b', configKey: 'first' }),
    BullModule.registerQueue({ name: 'c', configKey: 'second' }),
  ]);
  for (const [name, kiq] of Object.entries({ a: plain, b: first, c: second })) {
    await app.get<Queue>(getQueueToken(name)).add({});
    expect(await kiq.counts({ queue: name })).toMatchObject({ waiting: 1 });
  }
  await app.close();
});

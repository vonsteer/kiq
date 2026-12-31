import 'reflect-metadata';
import { randomUUID } from 'node:crypto';
import * as old from '@nestjs/bull';
import { Test } from '@nestjs/testing';
import type { Queue } from '@vonsteer/kiq/bull';
import * as next from '@vonsteer/kiq/nestjs/bull';
import type { Queue as OldQueue } from 'bull';
import { expect, it } from 'vitest';
import { redisUrl } from './env.js';
import { testKiq } from './helpers.js';

const name = `side-by-side-${randomUUID()}`;

@old.Processor(name)
@next.Processor(name)
class MailProcessor {
  @old.Process('welcome')
  @next.Process('welcome')
  async welcome(job: { data: string }): Promise<string> {
    return `sent ${job.data}`;
  }
}

it('runs one processor on Bull and on kiq in the same app', async () => {
  const app = await Test.createTestingModule({
    imports: [
      old.BullModule.forRoot({ url: redisUrl }),
      old.BullModule.registerQueue({ name }),
      next.BullModule.forRoot({ kiq: testKiq() }),
      next.BullModule.registerQueue({ name }),
    ],
    providers: [MailProcessor],
  }).compile();
  await app.init();
  const oldQueue = app.get<OldQueue>(old.getQueueToken(name), { strict: false });
  const nextQueue = app.get<Queue>(next.getQueueToken(name), { strict: false });
  const results = [
    (await oldQueue.add('welcome', 'ada')).finished(),
    (await nextQueue.add('welcome', 'bob')).finished(),
  ];
  expect(await Promise.all(results)).toEqual(['sent ada', 'sent bob']);
  expect((await oldQueue.getJobCounts()).completed).toBe(1);
  await oldQueue.obliterate();
  await app.close();
}, 15_000);

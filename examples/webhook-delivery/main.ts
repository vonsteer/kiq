import 'reflect-metadata';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { createKiq, memoryBackend } from '@vonsteer/kiq';
import type { Queue } from '@vonsteer/kiq/bull';
import { BullModule, getQueueToken } from '@vonsteer/kiq/nestjs/bull';
import { HttpClient } from './http-client.js';
import { WEBHOOKS, WebhookProcessor } from './webhook.processor.js';

const kiq = createKiq({ backend: memoryBackend() });

@Module({
  imports: [BullModule.forRoot({ kiq }), BullModule.registerQueue({ name: WEBHOOKS })],
  providers: [HttpClient, WebhookProcessor],
})
class AppModule {}

const app = await NestFactory.createApplicationContext(AppModule);
const queue = app.get<Queue>(getQueueToken(WEBHOOKS));
const retry = { attempts: 3, backoff: { type: 'exponential', delay: 200 } };
const jobs = await Promise.all(
  ['payment.created', 'payment.settled'].map((event) =>
    queue.add('deliver', { url: `https://example.com/${event}`, event }, retry),
  ),
);
await Promise.all(jobs.map((job) => job.finished()));
await app.close();

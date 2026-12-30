import { Inject } from '@nestjs/common';
import type { Job } from '@vonsteer/kiq/bull';
import { OnQueueCompleted, OnQueueFailed, Process, Processor } from '@vonsteer/kiq/nestjs/bull';
import { HttpClient } from './http-client.js';

export const WEBHOOKS = 'webhooks';

export interface Delivery {
  url: string;
  event: string;
}

@Processor(WEBHOOKS)
export class WebhookProcessor {
  readonly #http: HttpClient;

  constructor(@Inject(HttpClient) http: HttpClient) {
    this.#http = http;
  }

  @Process({ name: 'deliver', concurrency: 5 })
  async deliver(job: Job<Delivery>): Promise<number> {
    const status = await this.#http.post(job.data.url, { id: job.id, event: job.data.event });
    if (status >= 500) throw new Error(`${job.data.url} answered ${status}`);
    return status;
  }

  @OnQueueCompleted()
  delivered(job: Job<Delivery>, status: number): void {
    console.log(`delivered ${job.data.event} with ${status} on attempt ${job.attemptsMade + 1}`);
  }

  @OnQueueFailed()
  failed(job: Job<Delivery>, error: Error): void {
    console.log(`attempt ${job.attemptsMade} of ${job.data.event} failed: ${error.message}`);
  }
}

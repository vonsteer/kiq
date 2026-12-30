import { setTimeout as sleep } from 'node:timers/promises';
import { createKiq } from '@vonsteer/kiq';
import { type Kind, soakBackend } from './backends.ts';

const kind: Kind = process.argv[2] === 'sqs' ? 'sqs' : 'postgres';
const name = process.argv[3] ?? '';

const kiq = createKiq({ backend: soakBackend({ kind, name }).backend, idleWait: { minMs: 50, maxMs: 500 } });
kiq.task('work', { queue: name }, async () => {
  await sleep(Math.random() * 20);
  if (Math.random() < 0.01) throw new Error('random failure');
});

const worker = kiq.worker({ concurrency: 20, leaseMs: 5_000 });
worker.on('completed', (job) => process.send?.({ completed: job.id }));
worker.on('error', (error) => process.send?.({ error: error.message }));
process.on('disconnect', () => process.exit());
await worker.start();

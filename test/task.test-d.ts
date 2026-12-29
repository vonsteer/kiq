import { expectTypeOf, test } from 'vitest';
import { type Ctx, createKiq, memoryBackend } from '../src/index.js';

const kiq = createKiq({ backend: memoryBackend() });
const sendEmail = kiq.task('send-email', { queue: 'emails' }, async ({ to }: { to: string }, ctx) => {
  expectTypeOf(ctx).toEqualTypeOf<Ctx>();
  expectTypeOf(ctx.signal).toEqualTypeOf<AbortSignal>();
  return to.length;
});

test('the payload type comes from the handler', () => {
  expectTypeOf(sendEmail.kiq).parameter(0).toEqualTypeOf<{ to: string }>();
  // @ts-expect-error
  void sendEmail.kiq({ wrong: 1 });
  // @ts-expect-error
  void sendEmail.kiq({});
  // @ts-expect-error
  void sendEmail.kiq({ to: 1 });
});

test('the result type comes from the handler', async () => {
  const handle = await sendEmail.kiq({ to: 'a' });
  expectTypeOf(handle.result).returns.resolves.toEqualTypeOf<number>();
});

test('a task without a payload is sent without one', () => {
  const ping = kiq.task('ping', async () => 'pong');
  void ping.kiq();
});

test('a schedule takes the payload of its task', () => {
  kiq.schedule(sendEmail, { to: 'a' }, { name: 'x', cron: '0 1 * * *' });
  // @ts-expect-error
  kiq.schedule(sendEmail, { wrong: 1 }, { name: 'x', every: 1 });
});

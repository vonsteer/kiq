import { randomUUID } from 'node:crypto';
import { ListSubscriptionsByTopicCommand, PublishCommand, SubscribeCommand } from '@aws-sdk/client-sns';
import {
  CreateQueueCommand,
  DeleteMessageBatchCommand,
  DeleteQueueCommand,
  ListQueuesCommand,
  ListQueueTagsCommand,
} from '@aws-sdk/client-sqs';
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from 'vitest';
import { type SnsEvents, snsEvents } from '../src/backends/sqs/sns.js';
import { QueueEvents } from '../src/events.js';
import { DEADLINE } from './conformance.js';
import { isRealAws, snsArn, sqsUrl } from './env.js';
import { type AwsSetup, setUpAws } from './sqs-setup.js';

const quietLog = { debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() };
const queue = 'q';
let aws: AwsSetup;
let queuePrefix: string;
let bus: SnsEvents;

beforeAll(async () => {
  aws = await setUpAws();
});
afterAll(() => aws.close());

beforeEach(() => {
  queuePrefix = `kiq-test-ev-${randomUUID().slice(0, 8)}-`;
  bus = snsEvents({ client: aws.sns, sqs: aws.sqs, topicArn: aws.topicArn, queuePrefix });
});
afterEach(async () => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  await bus.close();
});

async function subscribedQueues(): Promise<string[]> {
  const list = new ListSubscriptionsByTopicCommand({ TopicArn: aws.topicArn });
  const { Subscriptions = [] } = await aws.sns.send(list);
  const names = Subscriptions.map(({ Endpoint }) => `${Endpoint?.split(':').at(-1)}`);
  return names.filter((name) => name.startsWith(queuePrefix)).sort();
}

async function createdQueues(): Promise<string[]> {
  const { QueueUrls = [] } = await aws.sqs.send(new ListQueuesCommand({ QueueNamePrefix: queuePrefix }));
  return QueueUrls.map((url) => `${url.split('/').at(-1)}`).sort();
}

async function leaveBehind(args: { name: string; tags?: Record<string, string> }): Promise<string> {
  const QueueName = `${queuePrefix}${args.name}.fifo`;
  const Attributes = { FifoQueue: 'true' };
  await aws.sqs.send(new CreateQueueCommand({ QueueName, Attributes, tags: args.tags }));
  const Endpoint = `${snsArn.replace(':sns:', ':sqs:')}:${QueueName}`;
  await aws.sns.send(new SubscribeCommand({ TopicArn: aws.topicArn, Protocol: 'sqs', Endpoint }));
  return QueueName;
}

function failOn(command: new (input: never) => object, client: 'sqs' | 'sns' = 'sqs'): void {
  const target: { send(...args: unknown[]): unknown } = aws[client];
  const send = target.send.bind(target);
  vi.spyOn(target, 'send').mockImplementation((...args) => {
    if (args[0] instanceof command) return Promise.reject(new Error('AccessDenied'));
    return send(...args);
  });
}

function listen(heard: string[], onLost: () => void = () => {}) {
  return bus.subscribe({ queue, onMessage: (message) => heard.push(message), onLost });
}

it('has one queue for all listeners of a process, and deletes it after the last one', async () => {
  const [first, second] = [listen([]), listen([])];
  await Promise.all([first.ready, second.ready]);
  const [name] = await subscribedQueues();
  expect(await subscribedQueues()).toEqual([name]);
  first.close();
  first.close();
  await listen([]).ready;
  expect(await subscribedQueues()).toEqual([name]);
  await bus.close();
  await bus.close();
  second.close();
  await expect.poll(subscribedQueues, { timeout: DEADLINE }).toEqual([]);
});

it('deletes what dead processes left behind, and nothing else', async () => {
  const minutesAgo = (minutes: number) => ({ 'kiq-alive-at': String(Date.now() - minutes * 60_000) });
  const dead = await leaveBehind({ name: 'dead', tags: minutesAgo(6) });
  const gone = await leaveBehind({ name: 'gone', tags: minutesAgo(1) });
  const alive = await leaveBehind({ name: 'alive', tags: minutesAgo(4) });
  const foreign = await leaveBehind({ name: 'foreign' });
  await aws.sqs.send(new DeleteQueueCommand({ QueueUrl: `${sqsUrl}/${gone}` }));
  await listen([]).ready;
  await bus.close();
  await expect.poll(subscribedQueues, { timeout: DEADLINE }).toEqual([alive, foreign]);
  await expect.poll(createdQueues, { timeout: 90_000 }).not.toContain(dead);
  for (const name of [alive, foreign]) {
    await aws.sqs.send(new DeleteQueueCommand({ QueueUrl: `${sqsUrl}/${name}` }));
  }
}, 120_000);

it('goes on when another process deletes the same dead queue first', async () => {
  const dead = await leaveBehind({ name: 'dead', tags: { 'kiq-alive-at': '1' } });
  const target: { send(...args: unknown[]): unknown } = aws.sqs;
  const send = target.send.bind(target);
  vi.spyOn(target, 'send').mockImplementation(async (command) => {
    const result = await send(command);
    if (command instanceof ListQueueTagsCommand) {
      await send(new DeleteQueueCommand({ QueueUrl: `${sqsUrl}/${dead}` }));
    }
    return result;
  });
  await listen([]).ready;
});

it.each([
  ['read the tags', ListQueueTagsCommand],
  ['delete a queue', DeleteQueueCommand],
])('rejects when it may not %s of a dead process', async (_, command) => {
  await leaveBehind({ name: 'dead', tags: { 'kiq-alive-at': '1' } });
  failOn(command);
  await expect(listen([]).ready).rejects.toThrow('AccessDenied');
});

it('rejects without the topic, and deletes the queue it made', async () => {
  const topicArn = `${snsArn}:kiq-test-missing.fifo`;
  const other = snsEvents({ client: aws.sns, sqs: aws.sqs, topicArn, queuePrefix });
  const { ready } = other.subscribe({ queue, onMessage: () => {}, onLost: () => {} });
  await expect(ready).rejects.toThrow();
  await other.close();
  await expect.poll(createdQueues, { timeout: 90_000 }).toEqual([]);
}, 120_000);

it('uses its own prefix for the queues if none is given', async () => {
  const create = vi.spyOn(aws.sqs, 'send').mockRejectedValue(new Error('stop here'));
  const other = snsEvents({ client: aws.sns, sqs: aws.sqs, topicArn: aws.topicArn });
  const { ready } = other.subscribe({ queue, onMessage: () => {}, onLost: () => {} });
  await expect(ready).rejects.toThrow('stop here');
  expect(create.mock.calls[0]?.[0].input).toMatchObject({
    QueueName: expect.stringMatching(/^kiq-events-.{36}\.fifo$/),
  });
});

it('listens again when its queue disappears', async () => {
  const events = new QueueEvents({ bus, queue, log: quietLog });
  const heard: string[] = [];
  events.on('completed', ({ id }) => heard.push(id));
  await events.ready();
  const [lost] = await subscribedQueues();
  await aws.sqs.send(new DeleteQueueCommand({ QueueUrl: `${sqsUrl}/${lost}` }));
  const isBack = async () => (await subscribedQueues()).some((name) => name !== lost);
  await expect.poll(isBack, { timeout: 90_000 }).toBe(true);
  const message = JSON.stringify({ type: 'completed', id: 'after', queue, name: 't' });
  await bus.publish({ queue, message });
  await expect.poll(() => heard, { timeout: DEADLINE }).toEqual(['after']);
  await events.close();
}, 120_000);

it('tells listeners once when it can no longer read', async () => {
  const onLost = vi.fn();
  const heard: string[] = [];
  await listen(heard, onLost).ready;
  failOn(DeleteMessageBatchCommand);
  await bus.publish({ queue, message: 'last' });
  await expect.poll(() => onLost.mock.calls.length, { timeout: DEADLINE }).toBe(1);
  expect(heard).toEqual(['last']);
});

it('sends the events of half a second in messages of at most 64 KB', async () => {
  const send = vi.spyOn(aws.sns, 'send');
  const heard: string[] = [];
  await listen(heard).ready;
  const messages = Array.from({ length: 100 }, (_, index) => `${index}`.padEnd(1_000, 'é'));
  await Promise.all(messages.map((message) => bus.publish({ queue, message })));
  const sent = send.mock.calls.flatMap(([command]) =>
    command instanceof PublishCommand ? [command.input] : [],
  );
  const sizes = sent.map(({ Message = '' }) => Buffer.byteLength(Message));
  expect(sizes).toHaveLength(4);
  expect(Math.max(...sizes)).toBeLessThan(65_536);
  await expect.poll(() => heard, { timeout: DEADLINE }).toEqual(messages);
});

it('goes on after an event message that could not be sent', async () => {
  failOn(PublishCommand, 'sns');
  await expect(bus.publish({ queue, message: 'lost' })).rejects.toThrow('AccessDenied');
  vi.restoreAllMocks();
  const heard: string[] = [];
  await listen(heard).ready;
  await bus.publish({ queue, message: 'next' });
  await expect.poll(() => heard, { timeout: DEADLINE }).toEqual(['next']);
});

it('skips messages it cannot read', async () => {
  const heard: string[] = [];
  await listen(heard).ready;
  for (const Message of ['nope', '{}', '[1]']) {
    const ids = { MessageGroupId: 'other', MessageDeduplicationId: randomUUID() };
    await aws.sns.send(new PublishCommand({ TopicArn: aws.topicArn, Message, ...ids }));
  }
  await bus.publish({ queue, message: 'good' });
  await expect.poll(() => heard, { timeout: DEADLINE }).toEqual(['good']);
});

it('shows every minute that it is alive', async () => {
  vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
  await listen([]).ready;
  const [name] = await subscribedQueues();
  const readTag = async () => {
    const { Tags } = await aws.sqs.send(new ListQueueTagsCommand({ QueueUrl: `${sqsUrl}/${name}` }));
    return Number(Tags?.['kiq-alive-at']);
  };
  const before = await readTag();
  expect(Date.now() - before).toBeLessThan(isRealAws ? 30_000 : 5_000);
  vi.advanceTimersByTime(60_000);
  await expect.poll(readTag, { timeout: DEADLINE }).toBeGreaterThan(before);
});

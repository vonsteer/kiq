import { type DynamicModule, Module, type OnModuleInit, type Scope, SetMetadata } from '@nestjs/common';
import { DiscoveryModule, DiscoveryService, MetadataScanner, ModuleRef } from '@nestjs/core';
import { type Job, Queue } from '../bull/index.js';
import { DEFAULT_JOB_NAME } from '../bull/process-args.js';
import type { QueueEvents, QueueOptions } from '../bull/types.js';
import type { Untyped } from '../untyped.js';
import {
  assertCanListen,
  bindMethod,
  findProcessors,
  methodMetadata,
  processorDecorator,
  type Wrapper,
} from './discovery.js';
import {
  type AsyncOptions,
  asRegistration,
  getQueueToken,
  type QueueRegistration,
  queueModule,
  rootModule,
} from './module.js';

export type { Untyped } from '../untyped.js';
export { type AsyncOptions, getQueueToken, InjectQueue, type QueueRegistration } from './module.js';

const PROCESS = 'kiq:bull:process';
const LISTENER = 'kiq:bull:listener';

export type BullRootModuleOptions = QueueOptions;
export type BullModuleOptions = Partial<QueueOptions> & QueueRegistration;
export type BullModuleAsyncOptions = QueueRegistration & AsyncOptions<Partial<QueueOptions>>;
export type SharedBullAsyncConfiguration = AsyncOptions<QueueOptions>;

export interface ProcessorOptions {
  name?: string;
  scope?: Scope;
}

export interface ProcessOptions {
  name?: string;
  concurrency?: number;
}

/** Limits a listener to jobs with this name or this id. */
export interface QueueEventOptions {
  name?: string;
  id?: string;
}

interface Listener extends QueueEventOptions {
  event: keyof QueueEvents<Untyped>;
}

export function Processor(options: string | ProcessorOptions = {}): ClassDecorator {
  return processorDecorator(typeof options === 'string' ? { name: options } : options);
}

export function Process(options: string | ProcessOptions = {}): MethodDecorator {
  return SetMetadata(PROCESS, typeof options === 'string' ? { name: options } : options);
}

type ListenerDecorator = (options?: QueueEventOptions) => MethodDecorator;

function listenerDecorator(event: Listener['event']): ListenerDecorator {
  return (options = {}) => SetMetadata(LISTENER, { ...options, event });
}

export const OnQueueActive: ListenerDecorator = listenerDecorator('active');
export const OnQueueCompleted: ListenerDecorator = listenerDecorator('completed');
export const OnQueueFailed: ListenerDecorator = listenerDecorator('failed');
export const OnQueueStalled: ListenerDecorator = listenerDecorator('stalled');
export const OnQueueProgress: ListenerDecorator = listenerDecorator('progress');
export const OnQueueWaiting: ListenerDecorator = listenerDecorator('waiting');
export const OnGlobalQueueActive: ListenerDecorator = listenerDecorator('global:active');
export const OnGlobalQueueCompleted: ListenerDecorator = listenerDecorator('global:completed');
export const OnGlobalQueueFailed: ListenerDecorator = listenerDecorator('global:failed');
export const OnGlobalQueueStalled: ListenerDecorator = listenerDecorator('global:stalled');
export const OnGlobalQueueProgress: ListenerDecorator = listenerDecorator('global:progress');
export const OnQueueError: () => MethodDecorator = () => listenerDecorator('error')();

class BullExplorer implements OnModuleInit {
  readonly #moduleRef: ModuleRef;
  readonly #discovery: DiscoveryService;
  readonly #scanner: MetadataScanner;

  constructor(moduleRef: ModuleRef, discovery: DiscoveryService, scanner: MetadataScanner) {
    this.#moduleRef = moduleRef;
    this.#discovery = discovery;
    this.#scanner = scanner;
  }

  onModuleInit(): void {
    for (const { wrapper, metadata } of findProcessors<ProcessorOptions>(this.#discovery)) {
      const queue = this.#moduleRef.get<Queue>(getQueueToken(metadata.name), { strict: false });
      for (const method of this.#scanner.getAllMethodNames(Object.getPrototypeOf(wrapper.instance))) {
        this.#register({ wrapper, method, queue });
      }
    }
  }

  #register({ wrapper, method, queue }: { wrapper: Wrapper; method: string; queue: Queue }): void {
    const process = methodMetadata<ProcessOptions>({ wrapper, method, key: PROCESS });
    const listener = methodMetadata<Listener>({ wrapper, method, key: LISTENER });
    if (!process && !listener) return;
    if (listener) assertCanListen(wrapper, method);
    const call = bindMethod({ moduleRef: this.#moduleRef, wrapper, method });
    if (listener) listen({ queue, listener, call });
    if (!process) return;
    queue.process(process.name ?? DEFAULT_JOB_NAME, process.concurrency ?? 1, call).catch(() => {});
  }
}

function listen(args: { queue: Queue; listener: Listener; call: (...args: Untyped[]) => Untyped }): void {
  const { queue, listener, call } = args;
  const { event, name, id } = listener;
  if (!name && !id) {
    queue.on(event, call);
    return;
  }
  queue.on(event, async (jobOrId: Job | string, ...rest: unknown[]) => {
    const job = typeof jobOrId === 'string' ? await queue.getJob(jobOrId) : jobOrId;
    if (job && (job.name === name || job.id === id)) await call(job, ...rest);
  });
}

@Module({
  imports: [DiscoveryModule],
  providers: [
    {
      provide: BullExplorer,
      inject: [ModuleRef, DiscoveryService, MetadataScanner],
      useFactory: (ref: ModuleRef, discovery: DiscoveryService, scanner: MetadataScanner) =>
        new BullExplorer(ref, discovery, scanner),
    },
  ],
})
class BullCoreModule {}

/** `BullModule` of `@nestjs/bull`, with `{ kiq }` in place of the Redis options. */
@Module({})
// biome-ignore lint/complexity/noStaticOnlyClass: has the shape of the module it replaces
export class BullModule {
  static forRoot(options: BullRootModuleOptions): DynamicModule;
  static forRoot(configKey: string, options: BullRootModuleOptions): DynamicModule;
  static forRoot(...args: [BullRootModuleOptions] | [string, BullRootModuleOptions]): DynamicModule {
    const [configKey, options] = args.length === 2 ? args : [undefined, args[0]];
    return rootModule({ module: BullModule, configKey, options: { useFactory: () => options } });
  }

  static forRootAsync(options: SharedBullAsyncConfiguration): DynamicModule;
  static forRootAsync(configKey: string, options: SharedBullAsyncConfiguration): DynamicModule;
  static forRootAsync(
    ...args: [SharedBullAsyncConfiguration] | [string, SharedBullAsyncConfiguration]
  ): DynamicModule {
    const [configKey, options] = args.length === 2 ? args : [undefined, args[0]];
    return rootModule({ module: BullModule, configKey, options });
  }

  static registerQueue(...queues: BullModuleOptions[]): DynamicModule {
    return BullModule.registerQueueAsync(...queues.map(asRegistration));
  }

  static registerQueueAsync(...queues: BullModuleAsyncOptions[]): DynamicModule {
    const build = (name: string, options: QueueOptions): Queue => new Queue(name, options);
    return queueModule({ module: BullModule, core: BullCoreModule, queues, build });
  }
}

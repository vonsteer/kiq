import {
  type DynamicModule,
  Module,
  type OnModuleDestroy,
  type OnModuleInit,
  type Scope,
  SetMetadata,
} from '@nestjs/common';
import { DiscoveryModule, DiscoveryService, MetadataScanner, ModuleRef } from '@nestjs/core';
import type { Kiq } from '../../kiq.js';
import {
  type Job,
  Queue,
  type QueueOptions,
  Worker,
  type WorkerEvents,
  type WorkerOptions,
} from '../bullmq/index.js';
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
  getSharedConfigToken,
  type QueueRegistration,
  queueModule,
  rootModule,
} from './module.js';

export type { Untyped } from '../untyped.js';
export { type AsyncOptions, getQueueToken, InjectQueue, type QueueRegistration } from './module.js';

const WORKER_EVENT = 'kiq:bullmq:worker-event';

export type BullRootModuleOptions = QueueOptions;
export type RegisterQueueOptions = Partial<QueueOptions> & QueueRegistration;
export type RegisterQueueAsyncOptions = QueueRegistration & AsyncOptions<Partial<QueueOptions>>;
export type SharedBullAsyncConfiguration = AsyncOptions<QueueOptions>;
export type NestWorkerOptions = Partial<WorkerOptions>;

export interface ProcessorOptions extends QueueRegistration {
  scope?: Scope;
}

type WorkerEvent = keyof WorkerEvents<Untyped, Untyped, string>;

const workers: WeakMap<WorkerHost, Worker> = new WeakMap();

/** The class every `@Processor` extends. */
export abstract class WorkerHost {
  get worker(): Worker {
    const worker = workers.get(this);
    if (!worker) throw new Error('"Worker" has not yet been initialized, use it after onModuleInit');
    return worker;
  }

  abstract process(job: Job, token?: string, signal?: AbortSignal): Promise<Untyped>;
}

export function Processor(queue: string | ProcessorOptions, worker: NestWorkerOptions = {}): ClassDecorator {
  return processorDecorator({ ...(typeof queue === 'string' ? { name: queue } : queue), worker });
}

export function OnWorkerEvent(event: WorkerEvent): MethodDecorator {
  return SetMetadata(WORKER_EVENT, event);
}

class BullExplorer implements OnModuleInit, OnModuleDestroy {
  readonly #moduleRef: ModuleRef;
  readonly #discovery: DiscoveryService;
  readonly #scanner: MetadataScanner;
  readonly #workers: Worker[] = [];

  constructor(moduleRef: ModuleRef, discovery: DiscoveryService, scanner: MetadataScanner) {
    this.#moduleRef = moduleRef;
    this.#discovery = discovery;
    this.#scanner = scanner;
  }

  onModuleInit(): void {
    for (const { wrapper, metadata } of findProcessors<ProcessorMetadata>(this.#discovery)) {
      const { instance } = wrapper;
      if (!(instance instanceof WorkerHost)) throw new Error(`${wrapper.name} has to extend WorkerHost`);
      const worker = this.#startWorker(wrapper, metadata);
      workers.set(instance, worker);
      for (const method of this.#scanner.getAllMethodNames(Object.getPrototypeOf(instance))) {
        this.#listen({ wrapper, method, worker });
      }
    }
  }

  /** Runs before the queues close and before the app disconnects what running jobs still use. */
  async onModuleDestroy(): Promise<void> {
    await Promise.all(this.#workers.map((worker) => worker.close()));
  }

  #startWorker(
    wrapper: Wrapper,
    { name = 'default', configKey, worker: options }: ProcessorMetadata,
  ): Worker {
    const process = bindMethod({
      moduleRef: this.#moduleRef,
      wrapper,
      method: 'process',
      prepare: (instance) => workers.set(instance, worker),
    });
    const worker = new Worker(name, process, { kiq: this.#kiqOf(name, configKey), ...options });
    this.#workers.push(worker);
    return worker;
  }

  #kiqOf(name: string, configKey: string | undefined): Kiq {
    try {
      return this.#moduleRef.get<Queue>(getQueueToken(name), { strict: false }).opts.kiq;
    } catch {
      return this.#moduleRef.get<QueueOptions>(getSharedConfigToken(configKey), { strict: false }).kiq;
    }
  }

  #listen({ wrapper, method, worker }: { wrapper: Wrapper; method: string; worker: Worker }): void {
    const event = methodMetadata<WorkerEvent>({ wrapper, method, key: WORKER_EVENT });
    if (!event) return;
    assertCanListen(wrapper, method);
    worker.on(event, bindMethod({ moduleRef: this.#moduleRef, wrapper, method }));
  }
}

interface ProcessorMetadata extends ProcessorOptions {
  worker: NestWorkerOptions;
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

/** `BullModule` of `@nestjs/bullmq`, with `{ kiq }` in place of the connection. */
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

  static registerQueue(...queues: RegisterQueueOptions[]): DynamicModule {
    return BullModule.registerQueueAsync(...queues.map(asRegistration));
  }

  static registerQueueAsync(...queues: RegisterQueueAsyncOptions[]): DynamicModule {
    const build = (name: string, options: QueueOptions): Queue => new Queue(name, options);
    return queueModule({ module: BullModule, core: BullCoreModule, queues, build });
  }
}

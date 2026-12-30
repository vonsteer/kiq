import {
  type DynamicModule,
  type FactoryProvider,
  Inject,
  type ModuleMetadata,
  type Provider,
  type Type,
} from '@nestjs/common';
import type { Untyped } from '../untyped.js';

export interface AsyncOptions<T> extends Pick<ModuleMetadata, 'imports'> {
  useFactory: (...args: Untyped[]) => Promise<T> | T;
  inject?: FactoryProvider['inject'];
}

export interface QueueRegistration {
  name?: string;
  /** Picks the `forRoot` options registered under this key. */
  configKey?: string;
}

interface ClosableQueue {
  close(): Promise<void>;
}

/** Not the token of `@nestjs/bull`, so both can run in one app. */
export function getQueueToken(name?: string): string {
  return `KiqQueue_${name || 'default'}`;
}

export function getSharedConfigToken(configKey?: string): string {
  return `KiqBullConfig_${configKey ?? 'default'}`;
}

export function InjectQueue(name?: string): PropertyDecorator & ParameterDecorator {
  return Inject(getQueueToken(name));
}

export function rootModule<T>(args: {
  module: Type;
  configKey?: string | undefined;
  options: AsyncOptions<T>;
}): DynamicModule {
  const { imports = [], inject = [], useFactory } = args.options;
  const token = getSharedConfigToken(args.configKey);
  return {
    global: true,
    module: args.module,
    imports,
    providers: [{ provide: token, inject, useFactory }],
    exports: [token],
  };
}

/** The options of a queue win over those of `forRoot`, and the queue closes with the app. */
export function queueModule<T extends object>(args: {
  module: Type;
  core: Type;
  queues: (QueueRegistration & AsyncOptions<T>)[];
  build: (name: string, options: Untyped) => ClosableQueue;
}): DynamicModule {
  const providers = args.queues.map(
    ({ name = 'default', configKey, inject = [], useFactory }): Provider => ({
      provide: getQueueToken(name),
      inject: [{ token: getSharedConfigToken(configKey), optional: true }, ...inject],
      useFactory: async (shared: object | undefined, ...injected: unknown[]) => {
        const queue = args.build(name, { ...shared, ...(await useFactory(...injected)) });
        return Object.assign(queue, { onApplicationShutdown: () => queue.close() });
      },
    }),
  );
  return {
    module: args.module,
    imports: [args.core, ...args.queues.flatMap(({ imports = [] }) => imports)],
    providers,
    exports: providers,
  };
}

/** Turns the plain options of `registerQueue` into the form `registerQueueAsync` takes. */
export function asRegistration<T extends QueueRegistration>(
  options: T,
): QueueRegistration & AsyncOptions<Omit<T, keyof QueueRegistration>> {
  const { name, configKey, ...rest } = options;
  return { ...(name && { name }), ...(configKey && { configKey }), useFactory: () => rest };
}

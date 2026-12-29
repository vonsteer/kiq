import { applyDecorators, Injectable, type Scope, SetMetadata } from '@nestjs/common';
import { ContextIdFactory, type DiscoveryService, type ModuleRef, Reflector } from '@nestjs/core';
import type { Untyped } from '../untyped.js';

export type Wrapper = ReturnType<DiscoveryService['getProviders']>[number];

const PROCESSOR = 'kiq:processor';
const reflector = new Reflector();

export function processorDecorator<T extends { scope?: Scope }>(metadata: T): ClassDecorator {
  const { scope } = metadata;
  return applyDecorators(SetMetadata(PROCESSOR, metadata), Injectable(scope === undefined ? {} : { scope }));
}

/** Every provider with `@Processor`, once per instance. */
export function findProcessors<T>(discovery: DiscoveryService): { wrapper: Wrapper; metadata: T }[] {
  const seen = new Set<unknown>();
  return discovery.getProviders().flatMap((wrapper) => {
    const type = wrapper.metatype && !wrapper.inject ? wrapper.metatype : wrapper.instance?.constructor;
    const metadata = type && reflector.get<T | undefined>(PROCESSOR, type);
    if (wrapper.isAlias || !metadata || seen.has(wrapper.instance)) return [];
    seen.add(wrapper.instance);
    return [{ wrapper, metadata }];
  });
}

export function methodMetadata<T>(args: { wrapper: Wrapper; method: string; key: string }): T | undefined {
  return reflector.get<T | undefined>(args.key, args.wrapper.instance[args.method]);
}

/** Calls a method of a processor. A request-scoped processor gets a new instance for every job. */
export function bindMethod(args: {
  moduleRef: ModuleRef;
  wrapper: Wrapper;
  method: string;
  prepare?: (instance: Untyped) => void;
}): (...args: Untyped[]) => Untyped {
  const { moduleRef, wrapper, method, prepare } = args;
  if (wrapper.isDependencyTreeStatic()) return wrapper.instance[method].bind(wrapper.instance);
  return async (...given) => {
    const contextId = ContextIdFactory.getByRequest(given[0]);
    moduleRef.registerRequestByContextId(given[0], contextId);
    const instance = await moduleRef.resolve(wrapper.token, contextId, { strict: false });
    prepare?.(instance);
    return instance[method](...given);
  };
}

export function assertCanListen(wrapper: Wrapper, method: string): void {
  if (wrapper.isDependencyTreeStatic()) return;
  throw new Error(
    `${wrapper.name}.${method} can't listen to events, because ${wrapper.name} is request-scoped`,
  );
}

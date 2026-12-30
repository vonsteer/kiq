import { EventEmitter } from 'node:events';
import { KiqUnsupportedError } from '../../errors.js';

type Refusals<Name extends string> = { [N in Name]: (...args: unknown[]) => never };

export type RefusingClass<
  Method extends string,
  Static extends string = never,
> = (new () => Refusals<Method>) & Refusals<Static>;

export type RefusingEmitter<Method extends string, Static extends string = never> = (new <
  Events extends Record<keyof Events, unknown[]>,
>() => EventEmitter<Events> & Refusals<Method>) &
  Refusals<Static>;

const NODE_EVENTS = ['newListener', 'removeListener'];

export function unsupported(option: string): KiqUnsupportedError {
  return new KiqUnsupportedError({ option, by: '@vonsteer/kiq/bullmq' });
}

export function assertSupportedKeys(args: {
  given: object;
  supported: readonly string[];
  path?: string;
}): void {
  const { given, supported, path = '' } = args;
  for (const [key, value] of Object.entries(given)) {
    if (value !== undefined && !supported.includes(key)) throw unsupported(`${path}${key}`);
  }
}

/** A base class whose listed methods all throw `KiqUnsupportedError`. */
export function refusingClass<Method extends string, Static extends string>(args: {
  methods: readonly Method[];
  statics: readonly Static[];
}): RefusingClass<Method, Static>;
export function refusingClass(args: { methods: readonly string[]; statics: readonly string[] }): object {
  class Refusing {}
  defineRefusals(Refusing.prototype, args.methods);
  defineRefusals(Refusing, args.statics);
  return Refusing;
}

/** Like `refusingClass`, for an event emitter that also refuses listeners for events it never emits. */
export function refusingEmitter<Method extends string, Static extends string = never>(args: {
  methods: readonly Method[];
  statics?: readonly Static[];
  events: readonly string[];
}): RefusingEmitter<Method, Static>;
export function refusingEmitter(args: {
  methods: readonly string[];
  statics?: readonly string[];
  events: readonly string[];
}): object {
  const events = [...args.events, ...NODE_EVENTS];
  class Refusing extends EventEmitter {
    constructor() {
      super();
      this.on('newListener', (event) => {
        if (!events.includes(event)) throw unsupported(`the ${String(event)} event`);
      });
    }
  }
  defineRefusals(Refusing.prototype, args.methods);
  defineRefusals(Refusing, args.statics ?? []);
  return Refusing;
}

function defineRefusals(target: object, names: readonly string[]): void {
  for (const name of names) {
    const value = (): never => {
      throw unsupported(name);
    };
    Object.defineProperty(target, name, { value, configurable: true, writable: true });
  }
}

/** Not in kiq: its constructor throws. Listen to the events of a `Worker`. */
export class QueueEvents {
  constructor(..._args: unknown[]) {
    throw unsupported('QueueEvents');
  }
}

/** Not in kiq: its constructor throws. */
export class FlowProducer {
  constructor(..._args: unknown[]) {
    throw unsupported('FlowProducer');
  }
}

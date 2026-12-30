import type { Ctx } from '../task.js';

const contexts = new WeakMap<object, Ctx>();

/** Lets a Bull or BullMQ job change itself, because only the worker that runs a job can. */
export function setContext(job: object, ctx: Ctx): void {
  contexts.set(job, ctx);
}

export function contextOf(job: object): Ctx | undefined {
  return contexts.get(job);
}

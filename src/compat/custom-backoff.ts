import type { Backoff, BuiltInBackoff, CustomBackoff } from '../types.js';

interface NamedBackoff {
  type: string;
  delay?: number;
  options?: unknown;
}

export function isBuiltIn(type: string): type is BuiltInBackoff['type'] {
  return type === 'fixed' || type === 'exponential';
}

export function toCustomBackoff({ type, options, ...delay }: NamedBackoff): CustomBackoff {
  return { type: 'custom', name: type, ...delay, ...(options === undefined ? {} : { options }) };
}

/** Bull and BullMQ put the name of a custom backoff in `type`. */
export function fromKiqBackoff(backoff: Backoff): NamedBackoff {
  if (backoff.type !== 'custom') return backoff;
  const { name, type: _, ...rest } = backoff;
  return { type: name, ...rest };
}

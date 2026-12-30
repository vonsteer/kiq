import type { JobRef, JobState } from '../../types.js';

let sequence = 0;

export function jobKey({ queue, id }: JobRef): string {
  return `job#${JSON.stringify([queue, id])}`;
}

export function pendingKey({
  queue,
  priority = 0,
}: {
  queue: string;
  priority?: number | undefined;
}): string {
  return `${queue}#p${priority}`;
}

export function stateKey({ queue, state }: { queue: string; state: JobState }): string {
  return `${queue}#${state}`;
}

export function nextInsertionKey(createdAt: number): string {
  sequence += 1;
  return `${sortable(createdAt)}#${sortable(sequence)}`;
}

export function dueKey({ runAt, insertionKey }: { runAt: number; insertionKey: string }): string {
  return `${sortable(runAt)}#${insertionKey}`;
}

export function runAtOf(dueKey: string): number {
  return Number.parseInt(dueKey, 10);
}

export function firstDueKeyAfter(time: number): string {
  return sortable(time + 1);
}

function sortable(value: number): string {
  return String(Math.ceil(value)).padStart(16, '0');
}

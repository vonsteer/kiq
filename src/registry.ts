import type { RegisteredTask } from './task.js';

interface TaskKey {
  queue: string;
  name: string;
}

export interface TaskRegistry {
  add(key: TaskKey, task: RegisteredTask): void;
  find(key: TaskKey): RegisteredTask | undefined;
  queues(): string[];
}

export function createRegistry(): TaskRegistry {
  const queues = new Map<string, Map<string, RegisteredTask>>();
  return {
    add({ queue, name }, task) {
      const tasks = queues.get(queue) ?? new Map<string, RegisteredTask>();
      if (tasks.has(name)) throw new Error(`queue ${queue} already has a task named ${name}`);
      queues.set(queue, tasks.set(name, task));
    },
    find: ({ queue, name }) => queues.get(queue)?.get(name),
    queues: () => [...queues.keys()],
  };
}

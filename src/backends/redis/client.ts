/** What kiq calls on a client. `Redis` and `Cluster` from ioredis and iovalkey have it. */
export interface RedisClient {
  evalsha(sha: string, keyCount: number, ...args: (string | number)[]): Promise<unknown>;
  eval(script: string, keyCount: number, ...args: (string | number)[]): Promise<unknown>;
  sadd(key: string, member: string): Promise<number>;
  srem(key: string, member: string): Promise<number>;
  smembers(key: string): Promise<string[]>;
  duplicate(): RedisSubscriber;
}

export interface RedisSubscriber {
  options: { enableOfflineQueue?: boolean | undefined };
  on(event: 'error', listener: (error: Error) => void): unknown;
  on(event: 'message', listener: (channel: string, message: string) => void): unknown;
  subscribe(channel: string): Promise<unknown>;
  disconnect(): void;
}

import { createHash } from 'node:crypto';
import add from './add.lua';
import childResults from './child-results.lua';
import claim from './claim.lua';
import type { RedisClient } from './client.js';
import counts from './counts.lua';
import extend from './extend.lua';
import finish from './finish.lua';
import get from './get.lua';
import list from './list.lua';
import nextRunAt from './next-run-at.lua';
import publish from './publish.lua';
import rateLimit from './rate-limit.lua';
import recordChild from './record-child.lua';
import release from './release.lua';
import remove from './remove.lua';
import retry from './retry.lua';
import runNow from './run-now.lua';
import shared from './shared.lua';
import update from './update.lua';

export type QueueScript =
  | 'add'
  | 'childResults'
  | 'claim'
  | 'counts'
  | 'extend'
  | 'finish'
  | 'get'
  | 'list'
  | 'nextRunAt'
  | 'publish'
  | 'recordChild'
  | 'release'
  | 'remove'
  | 'retry'
  | 'runNow'
  | 'update';

export interface Script {
  text: string;
  sha: string;
}

function script(text: string): Script {
  return { text, sha: createHash('sha1').update(text).digest('hex') };
}

function queueScript(text: string): Script {
  return script(`${shared}\n${text}`);
}

export const rateLimitScript: Script = script(rateLimit);

export const queueScripts: Record<QueueScript, Script> = {
  add: queueScript(add),
  childResults: queueScript(childResults),
  claim: queueScript(claim),
  counts: queueScript(counts),
  extend: queueScript(extend),
  finish: queueScript(finish),
  get: queueScript(get),
  list: queueScript(list),
  nextRunAt: queueScript(nextRunAt),
  publish: queueScript(publish),
  recordChild: queueScript(recordChild),
  release: queueScript(release),
  remove: queueScript(remove),
  retry: queueScript(retry),
  runNow: queueScript(runNow),
  update: queueScript(update),
};

export async function runScript(args: {
  client: RedisClient;
  script: Script;
  key: string;
  values: (string | number)[];
}): Promise<unknown> {
  const { client, script, key, values } = args;
  try {
    return await client.evalsha(script.sha, 1, key, ...values);
  } catch (error) {
    if (!isScriptMissing(error)) throw error;
    return client.eval(script.text, 1, key, ...values);
  }
}

function isScriptMissing(error: unknown): boolean {
  return error instanceof Error && error.message.startsWith('NOSCRIPT');
}

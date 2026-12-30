import { createHash } from 'node:crypto';
import type { Pool } from 'pg';
import type { EventBus } from '../../types.js';
import type { Listen } from './listener.js';
import { createNotifier } from './notifier.js';
import notifyEventsSql from './notify-events.sql';

const MAX_PAYLOAD_BYTES = 7_999;

/** Sends events with NOTIFY, on a channel for each queue. */
export function postgresEvents(args: { pool: Pool; schema: string; listen: Listen }): EventBus {
  const { pool, schema, listen } = args;
  const notify = createNotifier({ pool, sql: notifyEventsSql });
  let sent = 0;

  function channelOf(queue: string): string {
    const address = createHash('sha256').update(`${schema} ${queue}`).digest('hex');
    return `kiq_${address.slice(0, 32)}`;
  }

  return {
    async publish({ queue, message }) {
      sent += 1;
      const payload = `${sent} ${message}`;
      if (Buffer.byteLength(payload) > MAX_PAYLOAD_BYTES)
        throw new RangeError('the event is over 7,999 bytes');
      await notify(`${channelOf(queue)} ${payload}`);
    },

    subscribe: ({ queue, onMessage, onLost }) =>
      listen({
        channel: channelOf(queue),
        onMessage: (payload) => onMessage(payload.slice(payload.indexOf(' ') + 1)),
        onLost,
      }),
  };
}

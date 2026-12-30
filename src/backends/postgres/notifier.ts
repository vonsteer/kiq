import type { Pool } from 'pg';

/** NOTIFY takes a lock on the whole database, so calls that come in during one share the next. */
export function createNotifier({ pool, sql }: { pool: Pool; sql: string }): (text: string) => Promise<void> {
  const texts = new Set<string>();
  let running = Promise.resolve();
  let next: Promise<void> | undefined;

  async function send(): Promise<void> {
    next = undefined;
    const batch = [...texts];
    texts.clear();
    await pool.query(sql, [batch]);
  }

  return (text) => {
    texts.add(text);
    next ??= running.then(() => {
      const sending = send();
      running = sending.catch(() => {});
      return sending;
    });
    return next;
  };
}

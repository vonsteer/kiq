import addChildrenSql from './add-children.sql';
import addPausedQueuesSql from './add-paused-queues.sql';
import addProgressSql from './add-progress.sql';
import createDeduplicationsSql from './create-deduplications.sql';
import createTablesSql from './create-tables.sql';
import indexFinishedJobsSql from './index-finished-jobs.sql';

export const DEFAULT_SCHEMA = 'kiq';
const SCHEMA_NAME = /^[a-z_][a-z0-9_]*$/;

/** The SQL that creates the tables, one string per migration, to run with your own migration tool. */
export function migrations(schema: string = DEFAULT_SCHEMA): string[] {
  return [
    createTablesSql,
    addProgressSql,
    addPausedQueuesSql,
    indexFinishedJobsSql,
    createDeduplicationsSql,
    addChildrenSql,
  ].map(schemaWriter(schema));
}

export function schemaWriter(schema: string): (sql: string) => string {
  if (!SCHEMA_NAME.test(schema)) throw new RangeError(`invalid schema name ${JSON.stringify(schema)}`);
  return (sql) => sql.replace(/\bkiq\b/g, `"${schema}"`);
}

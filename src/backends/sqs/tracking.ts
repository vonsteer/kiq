import type { Rows } from './rows.js';

/** Keeps a row per job. Create it with `dynamoTracking()` of `@vonsteer/kiq/dynamodb`. */
export interface SqsTracking {
  readonly except: readonly string[];
  readonly keepCounts: boolean;
  openRows(onError: (error: unknown) => void): Rows;
}

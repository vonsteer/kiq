import { type BackoffDelay, backoffDelay } from '../../backoff.js';
import { fromKiqBackoff } from '../custom-backoff.js';
import type { BackoffStrategies } from './types.js';

/** Bull waits 1, 3, 7, ... times the delay, where BullMQ and kiq wait 1, 2, 4, ... times. */
export function bullBackoffDelay(strategies: BackoffStrategies = {}): BackoffDelay {
  return ({ backoff, attempt, error }) => {
    if (!backoff) return 0;
    const { type, options } = fromKiqBackoff(backoff);
    const strategy = Object.hasOwn(strategies, type) ? strategies[type] : undefined;
    if (strategy) return strategy(attempt, error, options);
    if (backoff.type === 'exponential') return Math.round((2 ** attempt - 1) * backoff.delay);
    return backoffDelay({ attempt, backoff });
  };
}

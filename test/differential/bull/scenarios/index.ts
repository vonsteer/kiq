import type { Scenario } from '../run-scenario.js';
import { concurrency } from './concurrency.js';
import { customBackoff } from './custom-backoff.js';
import { dedupe } from './dedupe.js';
import { delayed } from './delayed.js';
import { exponentialBackoff } from './exponential-backoff.js';
import { fifo } from './fifo.js';
import { finalFailure } from './final-failure.js';
import { fixedBackoff } from './fixed-backoff.js';
import { forcedClose } from './forced-close.js';
import { globalEvents } from './global-events.js';
import { gracefulClose } from './graceful-close.js';
import { mixedStates } from './mixed-states.js';
import { pause } from './pause.js';
import { priority } from './priority.js';
import { progress } from './progress.js';
import { rateLimit } from './rate-limit.js';
import { removeByCount } from './remove-by-count.js';
import { removeOnComplete } from './remove-on-complete.js';
import { removeWaiting } from './remove-waiting.js';
import { repeat } from './repeat.js';
import { runByHand } from './run-by-hand.js';
import { stalled } from './stalled.js';
import { timeout } from './timeout.js';
import { updateAndDiscard } from './update-and-discard.js';

export const scenarios: Scenario[] = [
  fifo,
  priority,
  delayed,
  dedupe,
  removeOnComplete,
  removeByCount,
  fixedBackoff,
  exponentialBackoff,
  customBackoff,
  finalFailure,
  globalEvents,
  progress,
  pause,
  updateAndDiscard,
  concurrency,
  rateLimit,
  repeat,
  removeWaiting,
  runByHand,
  stalled,
  gracefulClose,
  forcedClose,
  mixedStates,
  timeout,
];

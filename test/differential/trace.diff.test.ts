import { expect, it } from 'vitest';
import { checkDifferences, type KnownDifference } from './known-differences.js';
import { compareTraces, recordTrace } from './trace.js';

it('finds values that differ, and allows times to be close', () => {
  const expected = { jobs: { a: { state: 'failed' } }, starts: ['a', 'b'], times: { a: 100, b: 100 } };
  const actual = { jobs: {}, starts: ['b', 'a'], times: { a: 350, b: 351 } };
  expect(compareTraces({ expected, actual, toleranceMs: 250 })).toEqual([
    { path: 'jobs.a', expected: { state: 'failed' }, actual: undefined },
    { path: 'starts', expected: ['a', 'b'], actual: ['b', 'a'] },
    { path: 'times.b', expected: 100, actual: 351 },
  ]);
});

it('numbers jobs that share a name, and keeps the events of parallel jobs apart', () => {
  const recorder = recordTrace({ parallel: true });
  recorder.event('active', { id: '1', name: 'tick' });
  recorder.event('active', { id: '2', name: 'tick' });
  recorder.event('completed', { id: '1', name: 'tick' });
  expect(recorder.finish({ jobs: [], counts: {} })).toMatchObject({
    starts: ['tick', 'tick#2'],
    events: ['active tick {}', 'completed tick {}', 'active tick#2 {}'],
  });
});

it('reports what no entry explains, and entries that explain nothing', () => {
  const entry = (name: string, path: string): KnownDifference => ({
    name,
    comparisons: ['bull'],
    scenarios: ['s'],
    reason: '',
    explains: (difference) => difference.path === path,
  });
  const known = [entry('used', 'a'), entry('stale', 'c')];
  const [a, b] = ['a', 'b'].map((path) => ({ path, expected: 1, actual: 2 }));
  const differences = [a, b].flatMap((difference) => difference ?? []);
  expect(checkDifferences({ known, comparison: 'bull', scenario: 's', differences })).toEqual({
    unexplained: [b],
    unused: ['stale'],
  });
  expect(checkDifferences({ known, comparison: 'bull', scenario: 'other', differences })).toEqual({
    unexplained: differences,
    unused: [],
  });
});

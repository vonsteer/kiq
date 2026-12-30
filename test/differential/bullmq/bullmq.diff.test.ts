import { expect, it } from 'vitest';
import { checkDifferences, knownDifferences, missingScenarios } from '../known-differences.js';
import { compareTraces } from '../trace.js';
import { implementations } from './implementations.js';
import { runScenario } from './run-scenario.js';
import { scenarios } from './scenarios/index.js';

it.each(scenarios)('@vonsteer/kiq/bullmq behaves like BullMQ: $name', async (scenario) => {
  const expected = await runScenario(implementations.real, scenario);
  const actual = await runScenario(implementations.kiq, scenario);
  const differences = compareTraces({ expected, actual, toleranceMs: 250 });
  const checked = checkDifferences({
    known: knownDifferences,
    comparison: 'bullmq',
    scenario: scenario.name,
    differences,
  });
  expect(checked).toEqual({ unexplained: [], unused: [] });
});

it('has no known difference for a scenario that does not exist', () => {
  expect(missingScenarios({ comparisons: ['bullmq'], scenarios })).toEqual([]);
});

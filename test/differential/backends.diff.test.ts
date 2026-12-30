import { describe, expect, it } from 'vitest';
import { KiqUnsupportedError } from '../../src/errors.js';
import { type BackendOpener, openDynamo, openPostgres, openSqs } from './backends.js';
import { implementations, kiqOn } from './bullmq/implementations.js';
import { runScenario, type Scenario } from './bullmq/run-scenario.js';
import { scenarios } from './bullmq/scenarios/index.js';
import {
  type Comparison,
  checkDifferences,
  knownDifferences,
  missingScenarios,
} from './known-differences.js';
import { compareTraces, type Trace } from './trace.js';

const backends: { name: Comparison; open: BackendOpener; toleranceMs: number }[] = [
  { name: 'postgres', open: openPostgres, toleranceMs: 250 },
  { name: 'dynamodb', open: openDynamo, toleranceMs: 250 },
  { name: 'sqs', open: openSqs, toleranceMs: 1_000 },
];

const onRedis = new Map<Scenario, Promise<Trace>>();

function runOnRedis(scenario: Scenario): Promise<Trace> {
  const trace = onRedis.get(scenario) ?? runScenario(implementations.kiq, scenario);
  onRedis.set(scenario, trace);
  return trace;
}

async function runOrRefuse(open: BackendOpener, scenario: Scenario): Promise<Trace | { refused: string }> {
  try {
    return await runScenario(kiqOn(open), scenario);
  } catch (error) {
    if (error instanceof KiqUnsupportedError) return { refused: error.message };
    throw error;
  }
}

describe.each(backends)('kiq on $name', ({ name, open, toleranceMs }) => {
  it.each(scenarios)('behaves like kiq on Redis: $name', async (scenario) => {
    const expected = await runOnRedis(scenario);
    const actual = await runOrRefuse(open, scenario);
    const differences = compareTraces({ expected, actual, toleranceMs });
    const checked = checkDifferences({
      known: knownDifferences,
      comparison: name,
      scenario: scenario.name,
      differences,
    });
    expect(checked).toEqual({ unexplained: [], unused: [] });
  });
});

it('has no known difference for a scenario that does not exist', () => {
  const comparisons = backends.map(({ name }) => name);
  expect(missingScenarios({ comparisons, scenarios })).toEqual([]);
});

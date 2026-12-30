# kiq

TypeScript job queue. Core owns retries, backoff, time limits, rate limits, cron, payload offload and shutdown. Backends only store jobs and hand them out.

## Commands

| Command                                         | What it does                                        |
| ----------------------------------------------- | --------------------------------------------------- |
| `npm run check`                                 | Types and Biome                                     |
| `docker compose --profile cluster up -d --wait` | Postgres, Redis and ministack for the tests below   |
| `npm test`                                      | All tests and type tests, fails below 100% coverage |
| `npx vitest run --project unit <name>`          | One test file, without coverage                     |
| `npm run test:diff`                             | Same scenarios on Bull or BullMQ and on kiq         |
| `npm run test:soak`                             | 10,000 jobs with random errors and a killed worker  |
| `npm run build`                                 | ESM and CJS builds with types                       |

Set `KIQ_REDIS_CLUSTER=127.0.0.1:7100` to include the Redis Cluster tests.

## Rules for a change

1. Read the code standards below, the `Backend` interface in `src/types.ts` and `test/conformance.ts`. They are the contract.
2. Before you call a change done, `npm run check` and the tests that cover it must pass. Then re-read your diff and delete anything the change doesn't need.
3. Never commit credentials, or code and names from a private codebase. This repo is public.

## Code standards

The goal is code that Val can read top to bottom, understand, and rewrite by hand.

### Readability

- **Names carry the meaning.** A function says what it does (`claimDueJobs`, `releaseHeldLeases`, `backoffDelay`). If you feel you need a comment to explain what a block does, move the block into a function with that name instead.
- **Small pieces.** Functions stay under about 40 lines and files under about 250. One concept per file. Biome's `noExcessiveCognitiveComplexity` is set to 10.
- **Comments: the bare minimum.** Only a "why" that the code can't show, in one line (for example, why `release` gives the attempt back). No comments that repeat the code, no commented-out code, no banners. Public exports get a one-line TSDoc so they show up in the editor, and nothing more.
- **Plain control flow.** Early returns over nested `if`s. `switch` over a discriminated union that returns from every case, with no `default`, so a missing case doesn't compile. No clever generics, no decorators outside the NestJS layer, no metaprogramming.
- **Classes only where there is state to manage:** the `Worker`, and the compat `Queue` and `Worker` classes that must look like Bull's. Everything else is plain functions and object literals.
- **Object parameters** when a function takes two or more values of the same type: `remove({ queue, id })`, never `remove(queue, id)`.
- **Lua and SQL live in their own `.lua` and `.sql` files**, loaded by name, so they can be read and tested on their own.

This is the shape the worker loop should have. It shows the style, not the final code:

```ts
type Outcome =
  | { kind: 'completed'; result: unknown }
  | { kind: 'retry'; error: string; runAt: number }
  | { kind: 'failed'; error: string }
  | { kind: 'lost' };

async function processLease(lease: Lease): Promise<void> {
  const task = tasks.get(lease.job.name);
  if (!task) return failLease(lease, `no task named ${lease.job.name}`);
  if (hasUsedAllAttempts(lease.job, task)) return failLease(lease, 'stalled');
  const outcome = await runWithLease(task, lease);
  await settleLease(lease, outcome);
}

function settleLease(lease: Lease, outcome: Outcome): Promise<boolean> {
  switch (outcome.kind) {
    case 'completed':
      return backend.complete({ lease, result: outcome.result });
    case 'retry':
      return backend.retry({ lease, error: outcome.error, runAt: outcome.runAt });
    case 'failed':
      return backend.fail({ lease, error: outcome.error });
    case 'lost':
      return Promise.resolve(false);
  }
}
```

### Type safety

- `tsconfig.json`: `strict`, `noUncheckedIndexedAccess`, `exactOptionalPropertyTypes`, `noImplicitOverride`, `noImplicitReturns`, `noFallthroughCasesInSwitch`, `noPropertyAccessFromIndexSignature`, `verbatimModuleSyntax`, `isolatedDeclarations` (every export has an explicit type, which also keeps the API readable).
- Biome errors on: `noExplicitAny`, `noNonNullAssertion`, `useImportType`, `noParameterAssign`, `noExcessiveCognitiveComplexity` (10).
- **No `as` casts** outside the decoders. Anything read from Postgres, Redis, DynamoDB, SQS or S3 is `unknown` until a decoder in `src/codec.ts` checks it and returns a typed value, or throws `KiqCorruptJobError`. No schema library: the decoders are small hand-written functions.
- **States are a discriminated union.** A `completed` job always has `result` and `finishedAt`, a `failed` job always has `error`, and the compiler enforces it.
- **Payload types come from the handler.** `kiq.task('x', opts, async (data: Foo) => ...)` makes `task.kiq()` accept only `Foo` and `handle.result()` return the handler's type. Type tests (`test/*.test-d.ts`, run by `vitest --typecheck`) prove it, including the cases that must not compile.
- **Errors are classes with a `code`**: `KiqUnsupportedError`, `KiqTimeoutError`, `KiqPayloadTooLargeError`, `KiqCorruptJobError`, `UnrecoverableError`. Never throw strings.
- CI also runs `publint` and `@arethetypeswrong/cli`, so the ESM and CJS builds and their types resolve correctly for users.

### Tests

- Write the test first. Test what a user can see (states, results, ordering, counts), not internals.
- Coverage of `src` stays at 100% for statements, branches, functions and lines. Delete a branch that can never run, and don't use coverage-ignore comments.
- No sleeps longer than 2 s. Tests on the memory backend use fake timers. Tests on Postgres, Redis and ministack use short leases and unique queue and table names per test file, so files can run in parallel.
- Never change the conformance suite or a differential scenario to make one implementation pass. If a test is wrong, fix it for every implementation in the same change. If kiq behaves differently from BullMQ on purpose, add the difference to `test/differential/known-differences.ts` with a reason.

### Commits

Gitmoji followed by an imperative title, with the unicode emoji and not the `:shortcode:`. Examples: `🎉 Scaffold kiq`, `✨ Add Postgres backend`, `🐛 Release leases on close`, `✅ Add stalled job scenario`, `♻️ Split worker loop`, `📝 Write BullMQ migration guide`, `👷 Run differential tests in CI`, `🔧 Add ministack to compose`. Versions are handled by changesets, so the emoji doesn't drive releases.

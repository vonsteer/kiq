# Contributing

Bug reports, fixes, docs and ideas are all welcome.

## Report a bug

[Open an issue](https://github.com/vonsteer/kiq/issues/new) with the kiq version, the backend you use, what you expected and what happened. A small example that shows the bug helps the most.

## Suggest a feature

Open an issue before you write the code, so we can agree on the design first. Small fixes can go straight to a pull request.

## Set up

You need Node 22.12 or newer and Docker.

```sh
git clone https://github.com/vonsteer/kiq.git
cd kiq
npm ci
docker compose --profile cluster up -d --wait
npm test
```

Docker runs Postgres, Redis and an AWS emulator, so you don't need an AWS account.

| Command                                | What it does                                    |
| -------------------------------------- | ----------------------------------------------- |
| `npx vitest run --project unit <name>` | Runs one test file                              |
| `npm test`                             | Runs all tests, fails below 100% coverage       |
| `npm run test:diff`                    | Runs the same scenarios on Bull, BullMQ and kiq |
| `npm run check`                        | Checks types and lint                           |
| `npm run format`                       | Fixes the formatting                            |

## Open a pull request

1. Fork the repo and create a branch.
2. Add a test that fails without your change.
3. Run `npm run check` and `npm test`.
4. If you change the SQS backend, also run `test/sqs.test.ts` and `test/sqs-modes.test.ts` on real AWS. Set `KIQ_AWS_ACCOUNT` and `AWS_REGION`, and use credentials that are limited to `kiq-test-*`. The tests leave their queues and some tables behind, so delete those afterwards.
4. Give the pull request a title that users will understand, because it goes into the release notes.
5. Start the commit title with an emoji from [gitmoji](https://gitmoji.dev), for example `🐛 Release leases on close`.

The [code standards](AGENTS.md#code-standards) explain the style we follow. By contributing, you agree that your work is released under the [MIT license](LICENSE).

## Release

Maintainers publish a GitHub release with a new tag, such as `v0.2.0`, and let GitHub generate the notes. After CI passes and a maintainer approves the `npm` environment, the workflow publishes that version to npm. The version in `package.json` stays at `0.0.0`.

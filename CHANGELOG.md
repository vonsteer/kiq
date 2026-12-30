# @vonsteer/kiq

## 0.1.1

### Patch Changes

- 7551cb9: A job whose lease ends while its payload is still loading no longer starts its handler. A processor of `@vonsteer/kiq/nestjs/bull` that can't start now reports its error once instead of twice.

## 0.1.0

### Minor Changes

- 3748e7c: First release: Postgres, Redis, DynamoDB and SQS + DynamoDB backends, S3 payloads, schedules, and compatible APIs for `bull`, `bullmq`, `@nestjs/bull` and `@nestjs/bullmq`.

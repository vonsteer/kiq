import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { defineConfig, type Plugin } from 'vitest/config';

const src = (file: string): string => fileURLToPath(new URL(`./src/${file}`, import.meta.url));

const alias = [
  { find: /^@vonsteer\/kiq$/, replacement: src('index.ts') },
  { find: /^@vonsteer\/kiq\/postgres$/, replacement: src('backends/postgres/index.ts') },
  { find: /^@vonsteer\/kiq\/redis$/, replacement: src('backends/redis/index.ts') },
  { find: /^@vonsteer\/kiq\/valkey$/, replacement: src('backends/valkey.ts') },
  { find: /^@vonsteer\/kiq\/sqs$/, replacement: src('backends/sqs/index.ts') },
  { find: /^@vonsteer\/kiq\/dynamodb$/, replacement: src('backends/sqs/dynamodb.ts') },
  { find: /^@vonsteer\/kiq\/sns$/, replacement: src('backends/sqs/sns.ts') },
  { find: /^@vonsteer\/kiq\/s3$/, replacement: src('payloads/s3.ts') },
  { find: /^@vonsteer\/kiq\/dashboard$/, replacement: src('dashboard/index.ts') },
  { find: /^@vonsteer\/kiq\/bull$/, replacement: src('compat/bull/index.ts') },
  { find: /^@vonsteer\/kiq\/bullmq$/, replacement: src('compat/bullmq/index.ts') },
  { find: /^@vonsteer\/kiq\/nestjs\/bull$/, replacement: src('compat/nestjs/bull.ts') },
  { find: /^@vonsteer\/kiq\/nestjs\/bullmq$/, replacement: src('compat/nestjs/bullmq.ts') },
];

const textFiles: Plugin = {
  name: 'text-files',
  enforce: 'pre',
  resolveId(source, importer) {
    if (!importer || !/\.(lua|sql|html|css|client\.js)$/.test(source)) return null;
    return `${resolve(dirname(importer), source)}?raw`;
  },
};

const shared = { plugins: [textFiles], resolve: { alias } };

export default defineConfig({
  test: {
    coverage: { include: ['src/**/*.ts'], thresholds: { 100: true } },
    projects: [
      {
        ...shared,
        test: {
          name: 'unit',
          css: true,
          include: ['test/*.test.ts'],
          exclude: ['test/soak.test.ts'],
          typecheck: { enabled: true, include: ['test/*.test-d.ts'] },
          testTimeout: 60_000,
          hookTimeout: 60_000,
          expect: { poll: { timeout: 10_000 } },
        },
      },
      {
        ...shared,
        test: { name: 'diff', include: ['test/differential/**/*.diff.test.ts'], testTimeout: 60_000 },
      },
      {
        ...shared,
        test: { name: 'soak', include: ['test/soak.test.ts'], testTimeout: 300_000, fileParallelism: false },
      },
    ],
  },
});

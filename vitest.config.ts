import { fileURLToPath } from 'node:url';
import { defineConfig, type Plugin } from 'vitest/config';

const src = (file: string): string => fileURLToPath(new URL(`./src/${file}`, import.meta.url));

const alias = [
  { find: /^kiq$/, replacement: src('index.ts') },
  { find: /^kiq\/postgres$/, replacement: src('backends/postgres/index.ts') },
  { find: /^kiq\/redis$/, replacement: src('backends/redis/index.ts') },
  { find: /^kiq\/dynamodb$/, replacement: src('backends/dynamodb/index.ts') },
  { find: /^kiq\/sqs$/, replacement: src('backends/sqs/index.ts') },
  { find: /^kiq\/s3$/, replacement: src('payloads/s3.ts') },
  { find: /^kiq\/bull$/, replacement: src('compat/bull/index.ts') },
  { find: /^kiq\/bullmq$/, replacement: src('compat/bullmq/index.ts') },
  { find: /^kiq\/nestjs\/bull$/, replacement: src('compat/nestjs/bull.ts') },
  { find: /^kiq\/nestjs\/bullmq$/, replacement: src('compat/nestjs/bullmq.ts') },
];

const textFiles: Plugin = {
  name: 'text-files',
  enforce: 'pre',
  transform(code, id) {
    if (!/\.(lua|sql)$/.test(id)) return null;
    return { code: `export default ${JSON.stringify(code)};`, map: null };
  },
};

const integration = ['emulator-smoke', 'postgres', 'redis', 'redis-cluster', 'dynamodb', 'sqs', 's3'].map(
  (name) => `test/${name}.test.ts`,
);
const shared = { plugins: [textFiles], resolve: { alias } };

export default defineConfig({
  test: {
    projects: [
      {
        ...shared,
        test: {
          name: 'unit',
          include: ['test/*.test.ts'],
          exclude: [...integration, 'test/soak.test.ts'],
          typecheck: { enabled: true, include: ['test/*.test-d.ts'] },
        },
      },
      { ...shared, test: { name: 'int', include: integration, testTimeout: 60_000, hookTimeout: 60_000 } },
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

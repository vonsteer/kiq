import { defineConfig } from 'tsup';

export default defineConfig({
  entry: [
    'src/index.ts',
    'src/backends/{postgres,redis,dynamodb,sqs}/index.ts',
    'src/payloads/s3.ts',
    'src/compat/{bull,bullmq}/index.ts',
    'src/compat/nestjs/{bull,bullmq}.ts',
  ],
  format: ['esm', 'cjs'],
  dts: true,
  clean: true,
  splitting: true,
  sourcemap: true,
  loader: { '.lua': 'text', '.sql': 'text' },
});

import { defineConfig } from 'tsdown';

export default defineConfig({
  entry: [
    'src/index.ts',
    'src/backends/{postgres,redis,sqs}/index.ts',
    'src/backends/valkey.ts',
    'src/payloads/s3.ts',
    'src/compat/{bull,bullmq}/index.ts',
    'src/compat/nestjs/{bull,bullmq}.ts',
  ],
  format: ['esm', 'cjs'],
  dts: true,
  fixedExtension: false,
  sourcemap: true,
  loader: { '.lua': 'text', '.sql': 'text' },
});

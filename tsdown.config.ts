import { readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { defineConfig, type Rolldown } from 'tsdown';

const cssAsText: Rolldown.Plugin = {
  name: 'css-as-text',
  resolveId: (source, importer) =>
    importer && source.endsWith('.css') ? `${resolve(dirname(importer), source)}?raw` : null,
  load: (id) =>
    id.endsWith('.css?raw')
      ? { code: readFileSync(id.replace('?raw', ''), 'utf8'), moduleType: 'text' }
      : null,
};

export default defineConfig({
  entry: [
    'src/index.ts',
    'src/backends/{postgres,redis,sqs}/index.ts',
    'src/backends/valkey.ts',
    'src/backends/sqs/{dynamodb,sns}.ts',
    'src/payloads/s3.ts',
    'src/dashboard/index.ts',
    'src/compat/{bull,bullmq}/index.ts',
    'src/compat/nestjs/{bull,bullmq}.ts',
  ],
  format: ['esm', 'cjs'],
  dts: true,
  fixedExtension: false,
  sourcemap: true,
  plugins: [cssAsText],
  loader: { '.lua': 'text', '.sql': 'text', '.html': 'text', '.client.js': 'text' },
});

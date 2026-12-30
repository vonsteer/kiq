# Big payloads

Every backend has a [biggest payload](backends.md). To send more, keep big payloads in S3:

```ts
import { S3Client } from '@aws-sdk/client-s3';
import { s3Payloads } from '@vonsteer/kiq/s3';

const kiq = createKiq({
  backend,
  payloadStore: s3Payloads({ client: new S3Client(), bucket: 'my-jobs' }),
});
```

Payloads and results over 200 kB then go to S3, and handlers get them back as if nothing happened. Pass the same store in every process.

| Option           | Default |
| ---------------- | ------- |
| `prefix`         | `kiq/`  |
| `thresholdBytes` | 200,000 |

kiq never deletes these objects. Give the prefix a lifecycle rule that is longer than you keep jobs.

For another storage, pass an object with `thresholdBytes`, `put({ key, body })` and `get({ key })`.

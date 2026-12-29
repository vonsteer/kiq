import { GetObjectCommand, PutObjectCommand, type S3Client } from '@aws-sdk/client-s3';
import { KiqCorruptJobError } from '../errors.js';
import type { PayloadStore } from '../types.js';

export interface S3PayloadsOptions {
  client: S3Client;
  bucket: string;
  prefix?: string;
  thresholdBytes?: number;
}

/** Keeps big payloads in S3. kiq never deletes them, so give the prefix a lifecycle rule. */
export function s3Payloads(options: S3PayloadsOptions): PayloadStore {
  const { client, bucket, prefix = 'kiq/', thresholdBytes = 200_000 } = options;
  return {
    thresholdBytes,

    async put({ key, body }) {
      await client.send(
        new PutObjectCommand({
          Bucket: bucket,
          Key: prefix + key,
          Body: body,
          ContentType: 'application/json',
        }),
      );
    },

    async get({ key }) {
      const { Body } = await client.send(new GetObjectCommand({ Bucket: bucket, Key: prefix + key }));
      if (!Body) throw new KiqCorruptJobError(`payload ${key} has no body`);
      return Body.transformToString();
    },
  };
}

export const postgresUrl: string =
  process.env['KIQ_POSTGRES_URL'] ?? 'postgres://postgres:kiq@127.0.0.1:54329/postgres';

export const redisUrl: string = process.env['KIQ_REDIS_URL'] ?? 'redis://127.0.0.1:63799';

export const valkeyUrl: string = process.env['KIQ_VALKEY_URL'] ?? 'redis://127.0.0.1:63800';

export const aws: {
  endpoint: string;
  region: string;
  credentials: { accessKeyId: string; secretAccessKey: string };
} = {
  endpoint: process.env['KIQ_AWS_ENDPOINT'] ?? 'http://127.0.0.1:4566',
  region: 'us-east-1',
  credentials: { accessKeyId: '000000000000', secretAccessKey: 'test' },
};

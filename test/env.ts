export const postgresUrl: string =
  process.env['KIQ_POSTGRES_URL'] ?? 'postgres://postgres:kiq@127.0.0.1:54329/postgres';

export const redisUrl: string = process.env['KIQ_REDIS_URL'] ?? 'redis://127.0.0.1:63799';

export const valkeyUrl: string = process.env['KIQ_VALKEY_URL'] ?? 'redis://127.0.0.1:63800';

const awsAccount = process.env['KIQ_AWS_ACCOUNT'];
const region = process.env['AWS_REGION'] ?? 'us-east-1';
const emulator: {
  endpoint: string;
  region: string;
  credentials: { accessKeyId: string; secretAccessKey: string };
} = {
  endpoint: process.env['KIQ_AWS_ENDPOINT'] ?? 'http://127.0.0.1:4566',
  region: 'us-east-1',
  credentials: { accessKeyId: '000000000000', secretAccessKey: 'test' },
};

/** The emulator, or real AWS with the credentials of the shell when `KIQ_AWS_ACCOUNT` is set. */
export const aws: { region: string; endpoint?: string; credentials?: (typeof emulator)['credentials'] } =
  awsAccount ? { region } : emulator;

export const isRealAws: boolean = awsAccount !== undefined;

export const snsArn: string = `arn:aws:sns:${aws.region}:${awsAccount ?? emulator.credentials.accessKeyId}`;

export const sqsUrl: string = awsAccount
  ? `https://sqs.${region}.amazonaws.com/${awsAccount}`
  : `${emulator.endpoint}/${emulator.credentials.accessKeyId}`;

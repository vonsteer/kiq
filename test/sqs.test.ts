import { DynamoDBDocumentClient, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { sqsBackend } from '../src/backends/sqs/index.js';
import { runConformance } from './conformance.js';
import { connectAws, setUpAws } from './sqs-setup.js';

runConformance({
  name: 'sqs',
  async makeBackend() {
    const { options, dynamo, table, createQueue } = await setUpAws();
    const documents = DynamoDBDocumentClient.from(dynamo);
    const backend = sqsBackend(options);
    const { events } = connectAws(table.replace('kiq-test-', '')).options;
    return {
      backend,
      otherProcess: { ...backend, ...(events && { events }) },
      createQueue,
      async corrupt({ queue, id }) {
        await documents.send(
          new UpdateCommand({
            TableName: table,
            Key: { pk: `job#${queue}`, sk: id },
            UpdateExpression: 'SET opts = :opts',
            ExpressionAttributeValues: { ':opts': 'nope' },
          }),
        );
      },
    };
  },
});

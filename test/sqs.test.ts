import { DynamoDBDocumentClient, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { sqsBackend } from '../src/backends/sqs/index.js';
import { runConformance } from './conformance.js';
import { setUpAws } from './sqs-setup.js';

runConformance({
  name: 'sqs',
  async makeBackend() {
    const { options, dynamo, table, createQueue } = await setUpAws();
    const documents = DynamoDBDocumentClient.from(dynamo);
    return {
      backend: sqsBackend(options),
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

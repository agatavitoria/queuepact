/**
 * Integration test against a real or compatible SQS (ElasticMQ via docker-compose).
 * Only runs when SQS_ENDPOINT is set:  npm run test:sqs
 */
import { CreateQueueCommand, SQSClient } from '@aws-sdk/client-sqs';
import { ClassValidatorMessageValidator, type DeadLetterRecord, defineQueue, noopLogger, QueueClient } from 'queuepact';
import { IsString } from 'class-validator';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { SqsTransport } from 'queuepact/sqs';

const endpoint = process.env.SQS_ENDPOINT;

class TestDto {
  @IsString()
  message!: string;
}

const Queue = defineQueue({
  name: 'integration-test',
  schema: TestDto,
  retry: { maxAttempts: 2, backoff: 'fixed', initialDelayMs: 0 },
});

describe.skipIf(!endpoint)('SqsTransport (integration)', () => {
  const sqs = new SQSClient({
    endpoint,
    region: 'us-east-1',
    credentials: { accessKeyId: 'x', secretAccessKey: 'x' },
  });
  const client = new QueueClient({
    transport: new SqsTransport({ client: sqs, waitTimeSeconds: 1, logger: noopLogger }),
    validator: new ClassValidatorMessageValidator(),
    logger: noopLogger,
  });

  beforeAll(async () => {
    for (const QueueName of ['integration-test', 'integration-test-dlq']) {
      await sqs.send(new CreateQueueCommand({ QueueName }));
    }
  });

  afterAll(async () => {
    await client.close();
    sqs.destroy();
  });

  it('publishes, consumes, retries and sends to the DLQ', async () => {
    const received: string[] = [];
    await client.consume(Queue, (payload, ctx) => {
      received.push(`${payload.message}#${ctx.attempt}`);
      if (payload.message === 'fail') throw new Error('intentional error');
    });

    await client.publish(Queue, { message: 'ok' });
    await client.publish(Queue, { message: 'fail' });

    const deadline = Date.now() + 15_000;
    while (received.length < 3 && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 100));
    }
    expect(received.sort()).toEqual(['fail#1', 'fail#2', 'ok#1']);

    // Read the DLQ directly
    const dlq = new SqsTransport({ client: sqs, waitTimeSeconds: 1, logger: noopLogger });
    const records: DeadLetterRecord[] = [];
    await dlq.subscribe(
      'integration-test-dlq',
      async (m) => {
        records.push(JSON.parse(m.body));
        await m.ack();
      },
      { concurrency: 1, deadLetterQueue: null },
    );
    while (records.length < 1 && Date.now() < deadline + 5_000) {
      await new Promise((r) => setTimeout(r, 100));
    }
    await dlq.close();

    expect(records[0]).toMatchObject({
      reason: 'max-attempts',
      attempt: 2,
      original: { payload: { message: 'fail' } },
    });
  });
});

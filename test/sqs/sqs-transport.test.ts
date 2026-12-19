import { ReceiveMessageCommand } from '@aws-sdk/client-sqs';
import {
  BatchPublishError,
  defineQueue,
  MessageTooLargeError,
  noopLogger,
  QueueClient,
  type DeadLetterRecord,
  type QueueEvent,
  type ValidationResult,
} from 'queuepact';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { SqsTransport } from 'queuepact/sqs';
import { FakeSqsClient } from './fake-sqs-client';

class Order {
  id!: string;
}
const validator = {
  async validate<T>(_s: unknown, input: unknown): Promise<ValidationResult<T>> {
    const v = input as { id?: unknown };
    return typeof v?.id === 'string'
      ? { ok: true, value: v as T }
      : { ok: false, issues: [{ path: 'id', message: 'required' }] };
  },
};

// Retry with zero delay so the tests run fast
const OrderCreated = defineQueue({
  name: 'order-created',
  schema: Order,
  retry: { maxAttempts: 3, backoff: 'fixed', initialDelayMs: 0 },
});

async function waitFor(condition: () => boolean, timeoutMs = 3_000): Promise<void> {
  const start = Date.now();
  while (!condition()) {
    if (Date.now() - start > timeoutMs) throw new Error('timed out waiting for condition');
    await new Promise((r) => setTimeout(r, 5));
  }
}

describe('SqsTransport', () => {
  let client: QueueClient | undefined;
  afterEach(async () => {
    await client?.close();
    client = undefined;
  });

  function setup(fake = new FakeSqsClient(['order-created', 'order-created-dlq'])) {
    const transport = new SqsTransport({ client: fake.asClient(), waitTimeSeconds: 1, logger: noopLogger });
    client = new QueueClient({ transport, validator, logger: noopLogger });
    return { fake, transport, client };
  }

  it('publishes with attributes and resolves the URL by name', async () => {
    const { fake, client } = setup();
    await client.publish(OrderCreated, { id: '1' }, { delayMs: 1500 });

    const [sent] = fake.sent;
    expect(sent.QueueUrl).toBe(fake.url('order-created'));
    expect(sent.DelaySeconds).toBe(2);
    expect(sent.MessageAttributes).toEqual({
      type: { DataType: 'String', StringValue: 'order-created' },
      version: { DataType: 'String', StringValue: '1' },
    });
    expect(JSON.parse(sent.MessageBody!)).toMatchObject({ type: 'order-created', payload: { id: '1' } });
  });

  it('consumes and removes the message (ack = DeleteMessage)', async () => {
    const { fake, client } = setup();
    const handler = vi.fn();
    await client.consume(OrderCreated, handler);
    await client.publish(OrderCreated, { id: '1' });

    await waitFor(() => handler.mock.calls.length === 1);
    await waitFor(() => fake.messages('order-created').length === 0);
    expect(handler.mock.calls[0][1].attempt).toBe(1);
  });

  it('retry uses ChangeMessageVisibility and the attempt comes from ApproximateReceiveCount', async () => {
    const { fake, client } = setup();
    const attempts: number[] = [];
    await client.consume(OrderCreated, (_p, ctx) => {
      attempts.push(ctx.attempt);
      if (ctx.attempt < 2) throw new Error('temporary failure');
    });
    await client.publish(OrderCreated, { id: '1' });

    await waitFor(() => attempts.length === 2 && fake.messages('order-created').length === 0);
    expect(attempts).toEqual([1, 2]);
    expect(fake.messages('order-created-dlq')).toHaveLength(0);
  });

  it('after maxAttempts sends to the DLQ and removes from the source queue', async () => {
    const { fake, client } = setup();
    await client.consume(OrderCreated, () => {
      throw new Error('always fails');
    });
    await client.publish(OrderCreated, { id: '1' });

    await waitFor(() => fake.messages('order-created-dlq').length === 1);
    await waitFor(() => fake.messages('order-created').length === 0);
    const record = JSON.parse(fake.messages('order-created-dlq')[0].body) as DeadLetterRecord;
    expect(record).toMatchObject({ sourceQueue: 'order-created', reason: 'max-attempts', attempt: 3 });
  });

  it('sends an invalid payload to the DLQ on the first delivery', async () => {
    const { fake, transport, client } = setup();
    const handler = vi.fn();
    await client.consume(OrderCreated, handler);
    await transport.publish(
      'order-created',
      JSON.stringify({ id: 'x', type: 'order-created', version: 1, occurredAt: '2026-01-01T00:00:00Z', payload: {} }),
    );

    await waitFor(() => fake.messages('order-created-dlq').length === 1);
    expect(handler).not.toHaveBeenCalled();
    const record = JSON.parse(fake.messages('order-created-dlq')[0].body) as DeadLetterRecord;
    expect(record).toMatchObject({ reason: 'validation', attempt: 1, issues: [{ path: 'id' }] });
  });

  it('uses configured queueUrls without calling GetQueueUrl', async () => {
    const fake = new FakeSqsClient(['real-name-on-aws']);
    const send = vi.spyOn(fake, 'send');
    const transport = new SqsTransport({
      client: fake.asClient(),
      queueUrls: { 'order-created': fake.url('real-name-on-aws') },
      logger: noopLogger,
    });
    await transport.publish('order-created', '{}');
    expect(send).toHaveBeenCalledTimes(1);
    expect(fake.messages('real-name-on-aws')).toHaveLength(1);
    await transport.close();
  });

  it('fails clearly when the queue does not exist', async () => {
    const { client } = setup(new FakeSqsClient(['order-created']));
    // The DLQ "order-created-dlq" does not exist: the error shows up on consume, not later in production
    await expect(client.consume(OrderCreated, vi.fn())).rejects.toThrow(/order-created-dlq/);
  });

  it('respects concurrency', async () => {
    const { client } = setup();
    let running = 0;
    let maxRunning = 0;
    let done = 0;
    await client.consume(
      OrderCreated,
      async () => {
        running += 1;
        maxRunning = Math.max(maxRunning, running);
        await new Promise((r) => setTimeout(r, 20));
        running -= 1;
        done += 1;
      },
      { concurrency: 3 },
    );
    await Promise.all(Array.from({ length: 9 }, (_, i) => client.publish(OrderCreated, { id: String(i) })));

    await waitFor(() => done === 9);
    expect(maxRunning).toBe(3);
  });

  it('close waits for in-flight messages and stops long polling', async () => {
    const { client } = setup();
    let finished = false;
    let started = false;
    await client.consume(OrderCreated, async () => {
      started = true;
      await new Promise((r) => setTimeout(r, 100));
      finished = true;
    });
    await client.publish(OrderCreated, { id: '1' });
    await waitFor(() => started);

    const t0 = Date.now();
    await client.close();
    expect(finished).toBe(true);
    expect(Date.now() - t0).toBeLessThan(1_000);
  });
});

describe('SqsTransport — advanced features', () => {
  it('heartbeat extends visibility and avoids redelivery during a long handler', async () => {
    // 2s visibility: without the heartbeat, the message would reappear in the middle of the 2.5s handler
    const fake = new FakeSqsClient(['order-created', 'order-created-dlq'], { visibilityTimeoutMs: 2_000 });
    const transport = new SqsTransport({ client: fake.asClient(), waitTimeSeconds: 1, logger: noopLogger });
    const client = new QueueClient({ transport, validator, logger: noopLogger });
    const attempts: number[] = [];
    let done = false;
    await client.consume(OrderCreated, async (_p, ctx) => {
      attempts.push(ctx.attempt);
      await new Promise((r) => setTimeout(r, 2_500));
      done = true;
    });
    await client.publish(OrderCreated, { id: '1' });
    await waitFor(() => done && fake.messages('order-created').length === 0, 6_000);

    expect(attempts).toEqual([1]);
    expect(fake.visibilityChanges.filter((v) => v === 2).length).toBeGreaterThanOrEqual(1);
    await client.close();
  }, 10_000);

  it('publishBatch splits into batches of 10 and reports partial failures by index', async () => {
    const fake = new FakeSqsClient(['order-created']);
    const transport = new SqsTransport({ client: fake.asClient(), logger: noopLogger });
    const client = new QueueClient({ transport, validator, logger: noopLogger });

    await client.publishBatch(
      OrderCreated,
      Array.from({ length: 25 }, (_, i) => ({ id: String(i) })),
    );
    expect(fake.batches.map((b) => b.Entries?.length)).toEqual([10, 10, 5]);
    expect(fake.messages('order-created')).toHaveLength(25);

    fake.failBatchIds = new Set(['3']);
    const error = await client
      .publishBatch(
        OrderCreated,
        Array.from({ length: 5 }, (_, i) => ({ id: String(i) })),
      )
      .catch((e: unknown) => e);
    expect(error).toBeInstanceOf(BatchPublishError);
    expect((error as BatchPublishError).failed.map((f) => f.index)).toEqual([3]);
    await client.close();
  });

  it('receive() fetches a one-off batch (used by redrive)', async () => {
    const fake = new FakeSqsClient(['dlq']);
    const transport = new SqsTransport({ client: fake.asClient(), logger: noopLogger });
    await transport.publish('dlq', '{"a":1}');
    await transport.publish('dlq', '{"a":2}');
    const messages = await transport.receive('dlq', { maxMessages: 10, waitTimeMs: 0 });
    expect(messages.map((m) => m.body)).toEqual(['{"a":1}', '{"a":2}']);
    await messages[0].ack();
    await messages[1].retry(0);
    expect(fake.messages('dlq')).toHaveLength(1);
    await expect(
      messages[1].deadLetter({ reason: 'validation', error: { name: 'x', message: 'x' } }),
    ).rejects.toThrow();
    await transport.close();
  });

  it('exposes the 1 MiB limit so the core validates before sending', async () => {
    const fake = new FakeSqsClient(['order-created']);
    const transport = new SqsTransport({ client: fake.asClient(), logger: noopLogger });
    expect(transport.maxMessageBytes).toBe(1_048_576);
    const client = new QueueClient({ transport, validator, logger: noopLogger });
    await expect(client.publish(OrderCreated, { id: 'x'.repeat(1_100_000) })).rejects.toBeInstanceOf(
      MessageTooLargeError,
    );
    expect(fake.sent).toHaveLength(0);
    await client.close();
  });

  it('a ReceiveMessage error emits transport-error and the loop keeps going', async () => {
    const fake = new FakeSqsClient(['order-created', 'order-created-dlq']);
    const originalSend = fake.send.bind(fake);
    let failures = 2;
    fake.send = async (command: unknown, options?: { abortSignal?: AbortSignal }) => {
      if (command instanceof ReceiveMessageCommand && failures-- > 0) throw new Error('network is down');
      return originalSend(command, options);
    };
    const events: QueueEvent[] = [];
    const transport = new SqsTransport({
      client: fake.asClient(),
      waitTimeSeconds: 1,
      receiveErrorBackoffMs: 10,
      logger: noopLogger,
    });
    const client = new QueueClient({
      transport,
      validator,
      logger: noopLogger,
      instrumentation: [{ onEvent: (e) => events.push(e) }],
    });
    const handler = vi.fn();
    await client.consume(OrderCreated, handler);
    await client.publish(OrderCreated, { id: '1' });
    await waitFor(() => handler.mock.calls.length === 1);

    expect(events.filter((e) => e.type === 'transport-error')).toHaveLength(2);
    await client.close();
  });
});

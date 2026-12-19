import { InMemoryTransport } from 'queuepact/testing';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  defineQueue,
  MessageValidationError,
  noopLogger,
  NonRetryableError,
  QueueClient,
  type DeadLetterRecord,
} from 'queuepact';
import { fakeValidator, Order } from './helpers';

const OrderCreated = defineQueue({
  name: 'order-created',
  schema: Order,
  retry: { maxAttempts: 3, initialDelayMs: 5, maxDelayMs: 20 },
});

describe('QueueClient', () => {
  let transport: InMemoryTransport;
  let client: QueueClient;

  beforeEach(() => {
    transport = new InMemoryTransport();
    client = new QueueClient({ transport, validator: fakeValidator, logger: noopLogger });
  });

  afterEach(async () => {
    await client.close();
  });

  it('publishes with the standard envelope and delivers the validated payload to the handler', async () => {
    const handler = vi.fn();
    await client.consume(OrderCreated, handler);

    const envelope = await client.publish(OrderCreated, { id: '42' }, { correlationId: 'corr-1' });
    await transport.idle();

    expect(handler).toHaveBeenCalledTimes(1);
    const [payload, ctx] = handler.mock.calls[0];
    expect(payload).toBeInstanceOf(Order);
    expect(payload).toEqual({ id: '42' });
    expect(ctx.attempt).toBe(1);
    expect(ctx.envelope).toMatchObject({ id: envelope.id, type: 'order-created', version: 1, correlationId: 'corr-1' });
  });

  it('fails on the producer side when the payload is invalid (nothing is published)', async () => {
    await expect(client.publish(OrderCreated, { id: 123 } as unknown as Order)).rejects.toBeInstanceOf(
      MessageValidationError,
    );
    expect(transport.peek('order-created')).toHaveLength(0);
  });

  it('sends an invalid payload straight to the DLQ on the consumer side, without retrying', async () => {
    const handler = vi.fn();
    await client.consume(OrderCreated, handler);

    // Simulates a producer that does not use the package and publishes something off-contract
    await transport.publish(
      'order-created',
      JSON.stringify({
        id: 'm1',
        type: 'order-created',
        version: 1,
        occurredAt: new Date().toISOString(),
        payload: {},
      }),
    );
    await transport.idle();

    expect(handler).not.toHaveBeenCalled();
    const [dead] = transport.peekJson<DeadLetterRecord>('order-created-dlq');
    expect(dead.reason).toBe('validation');
    expect(dead.attempt).toBe(1);
    expect(dead.issues).toEqual([{ path: 'id', message: 'id must be a string', constraint: 'isString' }]);
    expect(dead.original).toMatchObject({ id: 'm1', payload: {} });
  });

  it('sends a malformed envelope to the DLQ with reason invalid-envelope', async () => {
    await client.consume(OrderCreated, vi.fn());
    await transport.publish('order-created', 'this is not json');
    await transport.idle();

    const [dead] = transport.peekJson<DeadLetterRecord>('order-created-dlq');
    expect(dead.reason).toBe('invalid-envelope');
    expect(dead.original).toBe('this is not json');
  });

  it('retries a failing handler up to maxAttempts and then sends to the DLQ', async () => {
    const attempts: number[] = [];
    await client.consume(OrderCreated, (_p, ctx) => {
      attempts.push(ctx.attempt);
      throw new Error('database is down');
    });

    await client.publish(OrderCreated, { id: '1' });
    await transport.idle();

    expect(attempts).toEqual([1, 2, 3]);
    const [dead] = transport.peekJson<DeadLetterRecord>('order-created-dlq');
    expect(dead.reason).toBe('max-attempts');
    expect(dead.error.message).toBe('database is down');
  });

  it('recovers on a later attempt', async () => {
    let calls = 0;
    await client.consume(OrderCreated, () => {
      calls += 1;
      if (calls === 1) throw new Error('flaky');
    });

    await client.publish(OrderCreated, { id: '1' });
    await transport.idle();

    expect(calls).toBe(2);
    expect(transport.peek('order-created-dlq')).toHaveLength(0);
  });

  it('sends NonRetryableError straight to the DLQ', async () => {
    const handler = vi.fn(() => {
      throw new NonRetryableError('customer does not exist');
    });
    await client.consume(OrderCreated, handler);
    await client.publish(OrderCreated, { id: '1' });
    await transport.idle();

    expect(handler).toHaveBeenCalledTimes(1);
    expect(transport.peekJson<DeadLetterRecord>('order-created-dlq')[0].reason).toBe('non-retryable');
  });

  it('discards a failed message when the queue has no DLQ', async () => {
    const NoDlq = defineQueue({ name: 'no-dlq', schema: Order, deadLetter: false, retry: { maxAttempts: 1 } });
    await client.consume(NoDlq, () => {
      throw new Error('x');
    });
    await client.publish(NoDlq, { id: '1' });
    await transport.idle();

    expect(transport.peek('no-dlq')).toHaveLength(0);
    expect(transport.peek('no-dlq-dlq')).toHaveLength(0);
  });

  it('respects the configured concurrency', async () => {
    let running = 0;
    let maxRunning = 0;
    await client.consume(
      OrderCreated,
      async () => {
        running += 1;
        maxRunning = Math.max(maxRunning, running);
        await new Promise((r) => setTimeout(r, 10));
        running -= 1;
      },
      { concurrency: 2 },
    );

    await Promise.all(Array.from({ length: 6 }, (_, i) => client.publish(OrderCreated, { id: String(i) })));
    await transport.idle();

    expect(maxRunning).toBe(2);
  });

  it('requires groupId for FIFO queues', async () => {
    const Fifo = defineQueue({ name: 'fifo', schema: Order, fifo: true });
    await expect(client.publish(Fifo, { id: '1' })).rejects.toThrow(/groupId/);
    await expect(client.publish(Fifo, { id: '1' }, { groupId: 'customer-1' })).resolves.toBeDefined();
  });

  it('cannot be used after being closed', async () => {
    await client.close();
    await expect(client.publish(OrderCreated, { id: '1' })).rejects.toThrow(/QueueClient/);
  });
});

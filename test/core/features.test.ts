import { InMemoryTransport } from 'queuepact/testing';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  BatchPublishError,
  defineQueue,
  getCurrentMessageContext,
  HandlerTimeoutError,
  MessageTooLargeError,
  MessageValidationError,
  noopLogger,
  QueueClient,
  type DeadLetterRecord,
  type Envelope,
  type MessageValidator,
  type QueueTransport,
  type ValidationResult,
} from 'queuepact';
import { fakeValidator, Order, rawEnvelope, sleep } from './helpers';

let clients: QueueClient[] = [];
function setup(
  options: { transport?: InMemoryTransport; validator?: MessageValidator; shutdownTimeoutMs?: number } = {},
) {
  const transport = options.transport ?? new InMemoryTransport();
  const client = new QueueClient({
    transport,
    validator: options.validator ?? fakeValidator,
    logger: noopLogger,
    shutdownTimeoutMs: options.shutdownTimeoutMs,
  });
  clients.push(client);
  return { transport, client };
}
afterEach(async () => {
  await Promise.all(clients.map((c) => c.close()));
  clients = [];
});

describe('handler timeout', () => {
  it('times out, aborts the signal and retries', async () => {
    const Slow = defineQueue({
      name: 'slow',
      schema: Order,
      timeoutMs: 30,
      retry: { maxAttempts: 2, backoff: 'fixed', initialDelayMs: 1 },
    });
    const { transport, client } = setup();
    const signals: AbortSignal[] = [];
    await client.consume(Slow, async (_p, ctx) => {
      signals.push(ctx.signal);
      await sleep(200);
    });
    await client.publish(Slow, { id: '1' });
    await transport.idle();

    expect(signals).toHaveLength(2);
    expect(signals[0].aborted).toBe(true);
    expect(signals[0].reason).toBeInstanceOf(HandlerTimeoutError);
    const [dead] = transport.peekJson<DeadLetterRecord>('slow-dlq');
    expect(dead).toMatchObject({ reason: 'max-attempts', error: { name: 'HandlerTimeoutError' } });
  });
});

describe('close with timeout', () => {
  it('does not wait forever and aborts stuck handlers', async () => {
    const Queue = defineQueue({ name: 'stuck', schema: Order });
    const { client } = setup({ shutdownTimeoutMs: 50 });
    let signal: AbortSignal | undefined;
    let started = false;
    await client.consume(Queue, async (_p, ctx) => {
      signal = ctx.signal;
      started = true;
      await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve));
    });
    await client.publish(Queue, { id: '1' });
    while (!started) await sleep(5);

    const t0 = Date.now();
    await client.close();
    expect(Date.now() - t0).toBeLessThan(1_000);
    expect(signal?.aborted).toBe(true);
  });
});

describe('versioning', () => {
  // v1 had "total"; v2 renamed it to "amount"
  const OrderV2 = defineQueue({
    name: 'order',
    schema: Order,
    version: 2,
    upcasters: { 1: (p: { id: string; total: number }) => ({ id: p.id, amount: p.total }) },
    retry: { maxAttempts: 2, backoff: 'fixed', initialDelayMs: 1 },
  });

  it('applies upcasters to old messages', async () => {
    const { transport, client } = setup();
    const handler = vi.fn();
    await client.consume(OrderV2, handler);
    await transport.publish('order', rawEnvelope({ type: 'order', version: 1, payload: { id: '1', total: 50 } }));
    await transport.idle();
    expect(handler.mock.calls[0][0]).toEqual({ id: '1', amount: 50 });
  });

  it('sends versions below the minimum to the DLQ', async () => {
    const Min2 = defineQueue({ name: 'order', schema: Order, version: 2, minVersion: 2 });
    const { transport, client } = setup();
    await client.consume(Min2, vi.fn());
    await transport.publish('order', rawEnvelope({ type: 'order', version: 1 }));
    await transport.idle();
    expect(transport.peekJson<DeadLetterRecord>('order-dlq')[0].reason).toBe('unsupported-version');
  });

  it('defers newer versions and sends them to the DLQ if they persist', async () => {
    const { transport, client } = setup();
    const handler = vi.fn();
    await client.consume(OrderV2, handler);
    await transport.publish('order', rawEnvelope({ type: 'order', version: 3 }));
    await transport.idle();
    expect(handler).not.toHaveBeenCalled();
    expect(transport.peekJson<DeadLetterRecord>('order-dlq')[0]).toMatchObject({
      reason: 'unsupported-version',
      attempt: 2,
    });
  });

  it('validates the version configuration', () => {
    expect(() => defineQueue({ name: 'a', schema: Order, version: 2, minVersion: 3 })).toThrow(/minVersion/);
    expect(() => defineQueue({ name: 'a', schema: Order, version: 2, upcasters: { 2: (p) => p } })).toThrow(/upcaster/);
  });
});

describe('strictType', () => {
  it('sends envelopes of another type to the DLQ', async () => {
    const Strict = defineQueue({ name: 'strict', schema: Order, strictType: true });
    const { transport, client } = setup();
    const handler = vi.fn();
    await client.consume(Strict, handler);
    await transport.publish('strict', rawEnvelope({ type: 'something-else' }));
    await transport.idle();
    expect(handler).not.toHaveBeenCalled();
    expect(transport.peekJson<DeadLetterRecord>('strict-dlq')[0].reason).toBe('unexpected-type');
  });
});

describe('maximum size', () => {
  it('rejects messages larger than the broker limit on the producer side', async () => {
    const { transport, client } = setup({ transport: new InMemoryTransport({ maxMessageBytes: 300 }) });
    const Queue = defineQueue({ name: 'large', schema: Order });
    await expect(client.publish(Queue, { id: 'x'.repeat(500) })).rejects.toBeInstanceOf(MessageTooLargeError);
    expect(transport.peek('large')).toHaveLength(0);
    await expect(client.publish(Queue, { id: 'small' })).resolves.toBeDefined();
  });
});

describe('publishBatch', () => {
  const Queue = defineQueue({ name: 'batch', schema: Order });

  it('publishes all messages and returns the envelopes', async () => {
    const { transport, client } = setup();
    const envelopes = await client.publishBatch(Queue, [{ id: '1' }, { id: '2' }, { id: '3' }]);
    expect(envelopes.map((e) => e.payload.id)).toEqual(['1', '2', '3']);
    expect(transport.peek('batch')).toHaveLength(3);
  });

  it('validates everything before sending: with one invalid item, nothing is published', async () => {
    const { transport, client } = setup();
    const error = await client
      .publishBatch(Queue, [{ id: '1' }, { id: 2 } as unknown as Order])
      .catch((e: unknown) => e);
    expect(error).toBeInstanceOf(MessageValidationError);
    expect((error as MessageValidationError).issues[0].path).toBe('[1].id');
    expect(transport.peek('batch')).toHaveLength(0);
  });

  it('without publishBatch on the transport, publishes one by one and reports partial failures', async () => {
    const memory = new InMemoryTransport();
    let n = 0;
    const transport: QueueTransport = {
      publish: async (queue, body, options) => {
        if (n++ === 1) throw new Error('second one failed');
        return memory.publish(queue, body, options);
      },
      subscribe: (...args) => memory.subscribe(...args),
      close: () => memory.close(),
    };
    const client = new QueueClient({ transport, validator: fakeValidator, logger: noopLogger });
    clients.push(client);
    const error = await client.publishBatch(Queue, [{ id: '1' }, { id: '2' }, { id: '3' }]).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(BatchPublishError);
    expect((error as BatchPublishError).failed.map((f) => f.index)).toEqual([1]);
    expect(memory.peek('batch')).toHaveLength(2);
  });
});

describe('automatic correlationId and causationId', () => {
  it('messages published inside a handler inherit the flow', async () => {
    const Orders = defineQueue({ name: 'orders', schema: Order });
    const Notifications = defineQueue({ name: 'notifications', schema: Order });
    const { transport, client } = setup();
    const contexts: unknown[] = [];

    // A function "far" from the handler, which does not receive the context as a parameter
    const notify = (id: string) => {
      contexts.push(getCurrentMessageContext()?.queue);
      return client.publish(Notifications, { id });
    };
    await client.consume(Orders, async (p) => {
      await notify(p.id);
    });

    const origin = await client.publish(Orders, { id: '1' }, { correlationId: 'flow-42' });
    const withoutCorrelation = await client.publish(Orders, { id: '2' });
    await transport.idle();

    const [n1, n2] = transport.peekJson<Envelope>('notifications');
    expect(n1).toMatchObject({ correlationId: 'flow-42', causationId: origin.id });
    // Without a correlationId on the origin, the origin message id is used
    expect(n2).toMatchObject({ correlationId: withoutCorrelation.id, causationId: withoutCorrelation.id });
    expect(contexts).toEqual(['orders', 'orders']);
    expect(getCurrentMessageContext()).toBeUndefined();
  });
});

describe('pluggable validator', () => {
  it('accepts any MessageValidator (e.g. a zod-like schema)', async () => {
    const zodLike = { _output: undefined as unknown as { name: string } };
    const validator: MessageValidator = {
      async validate<T>(_schema: unknown, input: unknown): Promise<ValidationResult<T>> {
        const v = input as { name?: unknown };
        return typeof v.name === 'string'
          ? { ok: true, value: v as T }
          : { ok: false, issues: [{ path: 'name', message: 'required' }] };
      },
    };
    const Queue = defineQueue({ name: 'zod', schema: zodLike });
    const { client } = setup({ validator });
    await expect(client.publish(Queue, { name: 'Agata' })).resolves.toBeDefined();
  });
});

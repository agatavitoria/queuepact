import { InMemoryTransport } from 'queuepact/testing';
import { describe, expect, it, vi } from 'vitest';
import { defineQueue, InMemoryIdempotencyStore, noopLogger, QueueClient, type QueueEvent } from 'queuepact';
import { fakeValidator, Order, rawEnvelope, sleep } from './helpers';

function setup(store = new InMemoryIdempotencyStore()) {
  const transport = new InMemoryTransport();
  const events: QueueEvent[] = [];
  const client = new QueueClient({
    transport,
    validator: fakeValidator,
    logger: noopLogger,
    idempotencyStore: store,
    instrumentation: [{ onEvent: (e) => events.push(e) }],
  });
  return { transport, client, store, events };
}

const Queue = defineQueue({
  name: 'order-created',
  schema: Order,
  idempotency: { ttlMs: 60_000, lockTtlMs: 5_000 },
  retry: { maxAttempts: 3, backoff: 'fixed', initialDelayMs: 1 },
});

describe('InMemoryIdempotencyStore', () => {
  it('acquires, completes, releases and expires', async () => {
    let now = 0;
    const store = new InMemoryIdempotencyStore(() => now);

    expect(await store.acquire('k', 100)).toBe('acquired');
    expect(await store.acquire('k', 100)).toBe('in-progress');
    now = 150; // the lock expired (the process died midway)
    expect(await store.acquire('k', 100)).toBe('acquired');
    await store.release('k');
    expect(await store.acquire('k', 100)).toBe('acquired');
    await store.complete('k', 1_000);
    expect(await store.acquire('k', 100)).toBe('completed');
    await store.release('k'); // does not remove a completed key
    expect(await store.acquire('k', 100)).toBe('completed');
    now = 2_000;
    expect(await store.acquire('k', 100)).toBe('acquired');
  });
});

describe('idempotent consumption', () => {
  it('runs the handler only once when the same message is delivered twice', async () => {
    const { transport, client, events } = setup();
    const handler = vi.fn();
    await client.consume(Queue, handler);

    const body = rawEnvelope({ id: 'same-id' });
    await transport.publish('order-created', body);
    await transport.idle();
    await transport.publish('order-created', body);
    await transport.idle();

    expect(handler).toHaveBeenCalledTimes(1);
    expect(events.filter((e) => e.type === 'duplicate-skipped')).toHaveLength(1);
    expect(transport.peek('order-created')).toHaveLength(0);
    await client.close();
  });

  it('releases the key when the handler fails, allowing a retry', async () => {
    const { transport, client, store } = setup();
    let calls = 0;
    await client.consume(Queue, () => {
      calls += 1;
      if (calls === 1) throw new Error('flaky');
    });
    await transport.publish('order-created', rawEnvelope({ id: 'e1' }));
    await transport.idle();

    expect(calls).toBe(2);
    expect(store.peek('order-created:e1')?.status).toBe('completed');
    await client.close();
  });

  it('defers (without counting towards the DLQ) when another instance is processing', async () => {
    const store = new InMemoryIdempotencyStore();
    const { transport, client, events } = setup(store);
    const Short = defineQueue({
      name: 'short',
      schema: Order,
      idempotency: { lockTtlMs: 50 },
      retry: { maxAttempts: 1, backoff: 'fixed', initialDelayMs: 10 },
    });
    // Simulates another instance holding the key
    await store.acquire('short:e1', 50);

    const handler = vi.fn();
    await client.consume(Short, handler);
    await transport.publish('short', rawEnvelope({ id: 'e1', type: 'short' }));
    await sleep(20);
    expect(handler).not.toHaveBeenCalled();
    await transport.idle();

    // Even with maxAttempts 1 it did not go to the DLQ: the lock expired and the message was processed
    expect(handler).toHaveBeenCalledTimes(1);
    expect(events.some((e) => e.type === 'deferred' && e.reason === 'in-progress')).toBe(true);
    expect(transport.peek('short-dlq')).toHaveLength(0);
    await client.close();
  });

  it('accepts a business key', async () => {
    const ByOrder = defineQueue({
      name: 'by-order',
      schema: Order,
      idempotency: { key: (_env, payload) => payload.id },
    });
    const { transport, client } = setup();
    const handler = vi.fn();
    await client.consume(ByOrder, handler);

    // Two different envelopes for the same order
    await client.publish(ByOrder, { id: 'order-9' });
    await client.publish(ByOrder, { id: 'order-9' });
    await transport.idle();

    expect(handler).toHaveBeenCalledTimes(1);
    expect(handler.mock.calls[0][1].idempotencyKey).toBe('by-order:order-9');
    await client.close();
  });

  it('requires a configured store for queues with idempotency', async () => {
    const client = new QueueClient({
      transport: new InMemoryTransport(),
      validator: fakeValidator,
      logger: noopLogger,
    });
    await expect(client.consume(Queue, vi.fn())).rejects.toThrow(/idempotencyStore/);
    await client.close();
  });

  it('treats a store error as a failure and retries', async () => {
    const store = new InMemoryIdempotencyStore();
    let failures = 1;
    const original = store.acquire.bind(store);
    store.acquire = async (key, ttl) => {
      if (failures-- > 0) throw new Error('redis is down');
      return original(key, ttl);
    };
    const { transport, client } = setup(store);
    const handler = vi.fn();
    await client.consume(Queue, handler);
    await client.publish(Queue, { id: '1' });
    await transport.idle();
    expect(handler).toHaveBeenCalledTimes(1);
    await client.close();
  });
});

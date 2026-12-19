import { InMemoryTransport } from 'queuepact/testing';
import diagnosticsChannel from 'node:diagnostics_channel';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  createMetricsInstrumentation,
  defineQueue,
  DIAGNOSTICS_CHANNEL_NAME,
  InMemoryIdempotencyStore,
  noopLogger,
  NonRetryableError,
  QueueClient,
  type QueueEvent,
  type QueueInstrumentation,
} from 'queuepact';
import { fakeValidator, Order } from './helpers';

const Queue = defineQueue({
  name: 'order-created',
  schema: Order,
  retry: { maxAttempts: 2, backoff: 'fixed', initialDelayMs: 1 },
  idempotency: true,
});

function setup(instrumentation: QueueInstrumentation[]) {
  const transport = new InMemoryTransport();
  const client = new QueueClient({
    transport,
    validator: fakeValidator,
    logger: noopLogger,
    instrumentation,
    idempotencyStore: new InMemoryIdempotencyStore(),
  });
  return { transport, client };
}

describe('instrumentation', () => {
  let client: QueueClient | undefined;
  afterEach(async () => {
    await client?.close();
  });

  it('emits events for success, retry, DLQ and duplicates', async () => {
    const events: QueueEvent[] = [];
    const s = setup([{ onEvent: (e) => events.push(e) }]);
    client = s.client;

    let calls = 0;
    await client.consume(Queue, (p) => {
      calls += 1;
      if (p.id === 'fail') throw new Error('boom');
      if (p.id === 'fatal') throw new NonRetryableError('cannot be done');
    });

    const ok = await client.publish(Queue, { id: 'ok' });
    await client.publish(Queue, { id: 'fail' });
    await client.publish(Queue, { id: 'fatal' });
    await s.transport.idle();
    // Re-send the same envelope: it must be recognized as a duplicate
    await client.publishEnvelope('order-created', ok);
    await s.transport.idle();

    const types = events.map((e) => e.type);
    expect(types.filter((t) => t === 'published')).toHaveLength(4);
    expect(types).toContain('processed');
    expect(types).toContain('retry-scheduled');
    expect(types).toContain('duplicate-skipped');
    const dead = events.filter((e) => e.type === 'dead-lettered');
    expect(dead.map((e) => e.type === 'dead-lettered' && e.reason).sort()).toEqual(['max-attempts', 'non-retryable']);
    expect(calls).toBe(4); // ok + 2x fail + fatal (the duplicate does not run the handler)

    const processed = events.find((e) => e.type === 'processed');
    expect(processed).toMatchObject({ queue: 'order-created', envelopeId: ok.id, attempt: 1 });
    if (processed?.type === 'processed') {
      expect(processed.durationMs).toBeGreaterThanOrEqual(0);
      expect(processed.ageMs).toBeGreaterThanOrEqual(0);
    }
  });

  it('nests wrappers in order, and headers injected on publish can be read on consume', async () => {
    const order: string[] = [];
    const received: Array<Record<string, string> | undefined> = [];
    const a: QueueInstrumentation = {
      async wrapPublish(info, next) {
        order.push('a:before');
        for (const e of info.envelopes) e.headers = { ...e.headers, traceparent: 'tp-123' };
        await next();
        order.push('a:after');
      },
      async wrapProcess(info, next) {
        received.push(info.envelope?.headers);
        const result = await next();
        order.push(`a:process:${result.outcome}`);
        return result;
      },
    };
    const b: QueueInstrumentation = {
      async wrapPublish(_info, next) {
        order.push('b:before');
        await next();
        order.push('b:after');
      },
    };
    const s = setup([a, b]);
    client = s.client;
    await client.consume(Queue, () => undefined);
    await client.publish(Queue, { id: '1' });
    await s.transport.idle();

    expect(order).toEqual(['a:before', 'b:before', 'b:after', 'a:after', 'a:process:processed']);
    expect(received[0]).toEqual({ traceparent: 'tp-123' });
  });

  it('does not let an error in onEvent affect processing', async () => {
    const s = setup([
      {
        onEvent: () => {
          throw new Error('broken listener');
        },
      },
    ]);
    client = s.client;
    const handler = vi.fn();
    await client.consume(Queue, handler);
    await client.publish(Queue, { id: '1' });
    await s.transport.idle();
    expect(handler).toHaveBeenCalledTimes(1);
  });

  it('publishes events to diagnostics_channel', async () => {
    const received: QueueEvent[] = [];
    const listener = (message: unknown) => received.push(message as QueueEvent);
    diagnosticsChannel.subscribe(DIAGNOSTICS_CHANNEL_NAME, listener);
    try {
      const s = setup([]);
      client = s.client;
      await client.publish(Queue, { id: '1' });
      expect(received.map((e) => e.type)).toEqual(['published']);
    } finally {
      diagnosticsChannel.unsubscribe(DIAGNOSTICS_CHANNEL_NAME, listener);
    }
  });

  it('also runs invalid envelopes through wrapProcess (with a null envelope)', async () => {
    const infos: Array<unknown> = [];
    const s = setup([
      {
        async wrapProcess(info, next) {
          infos.push(info.envelope);
          return next();
        },
      },
    ]);
    client = s.client;
    await client.consume(Queue, vi.fn());
    await s.transport.publish('order-created', 'broken');
    await s.transport.idle();
    expect(infos).toEqual([null]);
  });
});

describe('createMetricsInstrumentation', () => {
  it('turns events into counters and histograms', async () => {
    const counters: Record<string, number> = {};
    const histograms: string[] = [];
    const metrics = createMetricsInstrumentation(
      {
        counter: (name, value, attrs) => {
          const key = `${name}${JSON.stringify(attrs)}`;
          counters[key] = (counters[key] ?? 0) + value;
        },
        histogram: (name) => histograms.push(name),
      },
      { prefix: 'app' },
    );
    const transport = new InMemoryTransport();
    const client = new QueueClient({
      transport,
      validator: fakeValidator,
      logger: noopLogger,
      instrumentation: [metrics],
      idempotencyStore: new InMemoryIdempotencyStore(),
    });
    await client.consume(Queue, (p) => {
      if (p.id === 'x') throw new Error('failed');
    });
    await client.publishBatch(Queue, [{ id: 'a' }, { id: 'x' }]);
    await transport.idle();
    await client.close();

    expect(counters['app_published_total{"queue":"order-created"}']).toBe(2);
    expect(counters['app_processed_total{"queue":"order-created","outcome":"processed"}']).toBe(1);
    expect(counters['app_retries_total{"queue":"order-created"}']).toBe(1);
    expect(counters['app_dead_letters_total{"queue":"order-created","reason":"max-attempts"}']).toBe(1);
    expect(histograms).toContain('app_message_age_ms');
    expect(histograms).toContain('app_process_duration_ms');
  });
});

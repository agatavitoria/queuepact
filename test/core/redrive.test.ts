import { InMemoryTransport } from 'queuepact/testing';
import { describe, expect, it, vi } from 'vitest';
import { defineQueue, noopLogger, NonRetryableError, QueueClient, redriveDeadLetters, type Envelope } from 'queuepact';
import { fakeValidator, Order } from './helpers';

const Queue = defineQueue({ name: 'order-created', schema: Order, retry: { maxAttempts: 1 } });

async function fillDlq() {
  const transport = new InMemoryTransport({ receiveVisibilityMs: 50 });
  const client = new QueueClient({ transport, validator: fakeValidator, logger: noopLogger });
  const sub = await client.consume(Queue, (p) => {
    if (p.id.startsWith('fatal')) throw new NonRetryableError('cannot be done');
    throw new Error('failed');
  });
  await client.publishBatch(Queue, [{ id: 'error-1' }, { id: 'error-2' }, { id: 'fatal-1' }]);
  await transport.idle();
  await sub.close();
  return { transport, client };
}

describe('redriveDeadLetters', () => {
  it('moves messages filtered by reason back to the source queue, keeping the envelope', async () => {
    const { transport } = await fillDlq();
    expect(transport.peek('order-created-dlq')).toHaveLength(3);

    const result = await redriveDeadLetters({
      transport,
      deadLetterQueue: 'order-created-dlq',
      reasons: ['max-attempts'],
    });

    expect(result).toEqual({ moved: 2, skipped: 1, unreadable: 0 });
    const moved = transport.peekJson<Envelope<Order>>('order-created');
    expect(moved.map((e) => e.payload.id).sort()).toEqual(['error-1', 'error-2']);
    // The one not selected stays in the DLQ, visible again
    expect(transport.peek('order-created-dlq')).toHaveLength(1);
  });

  it('only counts on dry-run, and limit caps how many are moved', async () => {
    const { transport } = await fillDlq();
    const dry = await redriveDeadLetters({ transport, deadLetterQueue: 'order-created-dlq', dryRun: true });
    expect(dry.moved).toBe(3);
    expect(transport.peek('order-created')).toHaveLength(0);
    expect(transport.peek('order-created-dlq')).toHaveLength(3);

    const limited = await redriveDeadLetters({ transport, deadLetterQueue: 'order-created-dlq', limit: 1 });
    expect(limited.moved).toBe(1);
    expect(transport.peek('order-created')).toHaveLength(1);
  });

  it('consumes redriven messages normally', async () => {
    const { transport, client } = await fillDlq();
    await redriveDeadLetters({
      transport,
      deadLetterQueue: 'order-created-dlq',
      reasons: ['max-attempts'],
    });
    const handler = vi.fn();
    await client.consume(Queue, handler);
    await transport.idle();
    expect(handler).toHaveBeenCalledTimes(2);
    expect(handler.mock.calls[0][1].attempt).toBe(1); // the attempt count starts over
    await client.close();
  });

  it('requires a transport with receive()', async () => {
    const memory = new InMemoryTransport();
    await expect(
      redriveDeadLetters({
        transport: {
          publish: memory.publish.bind(memory),
          subscribe: memory.subscribe.bind(memory),
          close: memory.close.bind(memory),
        },
        deadLetterQueue: 'x',
      }),
    ).rejects.toThrow(/receive/);
  });
});

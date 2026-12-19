import { PGlite } from '@electric-sql/pglite';
import {
  defineQueue,
  MessageValidationError,
  noopLogger,
  QueueClient,
  type Envelope,
  type MessageValidator,
  type ValidationResult,
} from 'queuepact';
import { InMemoryTransport } from 'queuepact/testing';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { OutboxRelay, PostgresIdempotencyStore, PostgresOutbox } from 'queuepact/postgres';

// PGlite = real Postgres compiled to WASM, running inside the test process
let db: PGlite;

class Order {
  id!: string;
}
const validator: MessageValidator = {
  async validate<T>(_s: unknown, input: unknown): Promise<ValidationResult<T>> {
    const v = input as { id?: unknown };
    return typeof v?.id === 'string'
      ? { ok: true, value: v as T }
      : { ok: false, issues: [{ path: 'id', message: 'required' }] };
  },
};
const Queue = defineQueue({ name: 'order-created', schema: Order, idempotency: true });
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

beforeAll(async () => {
  db = new PGlite();
  await new PostgresIdempotencyStore(db).ensureTable();
  await PostgresOutbox.ensureTable(db);
  await db.query('CREATE TABLE orders (id text PRIMARY KEY)');
});
afterAll(async () => {
  await db.close();
});
beforeEach(async () => {
  await db.query('DELETE FROM queuepact_idempotency');
  await db.query('DELETE FROM queuepact_outbox');
  await db.query('DELETE FROM orders');
});

describe('PostgresIdempotencyStore', () => {
  it('acquires, completes, releases and respects expiration', async () => {
    const store = new PostgresIdempotencyStore(db);
    expect(await store.acquire('k', 1_000)).toBe('acquired');
    expect(await store.acquire('k', 1_000)).toBe('in-progress');
    await store.release('k');
    expect(await store.acquire('k', 50)).toBe('acquired');
    await sleep(80);
    expect(await store.acquire('k', 1_000)).toBe('acquired'); // the previous lock expired
    await store.complete('k', 60_000);
    expect(await store.acquire('k', 1_000)).toBe('completed');
    await store.release('k');
    expect(await store.acquire('k', 1_000)).toBe('completed');
  });

  it('purgeExpired removes only expired keys', async () => {
    const store = new PostgresIdempotencyStore(db);
    await store.complete('old', 1);
    await store.complete('new', 60_000);
    await sleep(10);
    expect(await store.purgeExpired()).toBe(1);
    expect(await store.acquire('new', 1_000)).toBe('completed');
  });

  it('inbox pattern: completion recorded in the handler transaction', async () => {
    const store = new PostgresIdempotencyStore(db);
    const transport = new InMemoryTransport();
    const client = new QueueClient({ transport, validator, logger: noopLogger, idempotencyStore: store });
    const handler = vi.fn(async (order: Order, ctx: { idempotencyKey?: string }) => {
      await db.transaction(async (tx) => {
        await tx.query('INSERT INTO orders (id) VALUES ($1)', [order.id]);
        await store.completeWith(tx, ctx.idempotencyKey!, 60_000);
      });
    });
    await client.consume(Queue, handler);

    const envelope = await client.publish(Queue, { id: 'p1' });
    await transport.idle();
    await client.publishEnvelope('order-created', envelope); // redelivery
    await transport.idle();

    expect(handler).toHaveBeenCalledTimes(1);
    expect((await db.query('SELECT id FROM orders')).rows).toEqual([{ id: 'p1' }]);
    await client.close();
  });

  it('rejects unsafe table names', () => {
    expect(() => new PostgresIdempotencyStore(db, { table: 'x; DROP TABLE y' })).toThrow(/x; DROP TABLE y/);
    expect(() => new PostgresIdempotencyStore(db, { table: 'app.idem' })).not.toThrow();
  });
});

describe('Outbox', () => {
  it('writes within the transaction: commit publishes, rollback discards', async () => {
    const outbox = new PostgresOutbox({ validator });

    await db.transaction(async (tx) => {
      await tx.query('INSERT INTO orders (id) VALUES ($1)', ['p1']);
      await outbox.add(tx, Queue, { id: 'p1' }, { correlationId: 'c-1' });
    });
    await db
      .transaction(async (tx) => {
        await tx.query('INSERT INTO orders (id) VALUES ($1)', ['p2']);
        await outbox.add(tx, Queue, { id: 'p2' });
        throw new Error('business rule failed');
      })
      .catch(() => undefined);

    const { rows } = await db.query<{ queue: string; envelope: Envelope<Order> }>(
      'SELECT queue, envelope FROM queuepact_outbox',
    );
    expect(rows).toHaveLength(1);
    expect(rows[0].envelope).toMatchObject({ type: 'order-created', correlationId: 'c-1', payload: { id: 'p1' } });
  });

  it('validates the payload before writing', async () => {
    const outbox = new PostgresOutbox({ validator });
    await expect(outbox.add(db, Queue, { id: 1 } as unknown as Order)).rejects.toBeInstanceOf(MessageValidationError);
  });

  it('relay publishes pending messages in order and marks them as published', async () => {
    const outbox = new PostgresOutbox({ validator });
    // Same transaction: identical created_at, the order comes from the seq column
    await db.transaction(async (tx) => {
      for (const id of ['a', 'b', 'c']) await outbox.add(tx, Queue, { id });
    });

    const transport = new InMemoryTransport();
    const client = new QueueClient({ transport, validator, logger: noopLogger });
    const relay = new OutboxRelay({ db, client });

    expect(await relay.relayOnce()).toBe(3);
    expect(await relay.relayOnce()).toBe(0);
    expect(transport.peekJson<Envelope<Order>>('order-created').map((e) => e.payload.id)).toEqual(['a', 'b', 'c']);

    const { rows } = await db.query<{ n: number }>(
      'SELECT count(*)::int AS n FROM queuepact_outbox WHERE published_at IS NOT NULL',
    );
    expect(rows[0].n).toBe(3);
    await client.close();
  });

  it('respects delayMs and reschedules with backoff when publishing fails', async () => {
    const outbox = new PostgresOutbox({ validator });
    await outbox.add(db, Queue, { id: 'later' }, { delayMs: 60_000 });
    await outbox.add(db, Queue, { id: 'now' });

    const transport = new InMemoryTransport();
    const client = new QueueClient({ transport, validator, logger: noopLogger });
    const publish = vi.spyOn(client, 'publishEnvelope').mockRejectedValueOnce(new Error('SQS is down'));
    const relay = new OutboxRelay({ db, client });

    expect(await relay.relayOnce()).toBe(1); // only "now" is available, and it fails
    const { rows } = await db.query<{ attempts: number; last_error: string; published_at: Date | null }>(
      `SELECT attempts, last_error, published_at FROM queuepact_outbox WHERE envelope->'payload'->>'id' = 'now'`,
    );
    expect(rows[0]).toMatchObject({ attempts: 1, last_error: 'SQS is down', published_at: null });
    expect(await relay.relayOnce()).toBe(0); // in backoff
    expect(publish).toHaveBeenCalledTimes(1);
    await client.close();
  });

  it('start/stop runs in a loop and purgePublished cleans up old rows', async () => {
    const outbox = new PostgresOutbox({ validator });
    const transport = new InMemoryTransport();
    const client = new QueueClient({ transport, validator, logger: noopLogger });
    const relay = new OutboxRelay({ db, client, intervalMs: 10 });
    relay.start();
    await outbox.add(db, Queue, { id: 'x' });
    for (let i = 0; i < 100 && transport.peek('order-created').length === 0; i++) await sleep(10);
    await relay.stop();
    expect(transport.peek('order-created')).toHaveLength(1);

    await sleep(5);
    expect(await relay.purgePublished(1)).toBe(1);
    await client.close();
  });
});

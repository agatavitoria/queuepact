import { defineQueue, noopLogger, QueueClient, type ValidationResult } from 'queuepact';
import { InMemoryTransport } from 'queuepact/testing';
import RedisMock from 'ioredis-mock';
import { describe, expect, it, vi } from 'vitest';
import { fromIoredis, fromNodeRedis, RedisIdempotencyStore, type NodeRedisLike } from 'queuepact/redis';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('RedisIdempotencyStore with ioredis', () => {
  it('acquires, completes, releases and respects expiration', async () => {
    const redis = new RedisMock();
    const store = new RedisIdempotencyStore(fromIoredis(redis), { prefix: 't:' });

    expect(await store.acquire('k', 100)).toBe('acquired');
    expect(await redis.get('t:k')).toBe('in-progress');
    expect(await store.acquire('k', 100)).toBe('in-progress');

    await store.release('k');
    expect(await store.acquire('k', 50)).toBe('acquired');
    await sleep(80); // the lock expires (the process "died")
    expect(await store.acquire('k', 1_000)).toBe('acquired');

    await store.complete('k', 1_000);
    expect(await store.acquire('k', 100)).toBe('completed');
    await store.release('k'); // does not remove a completed key
    expect(await store.acquire('k', 100)).toBe('completed');
  });

  it('integrates with QueueClient: a duplicate does not run the handler', async () => {
    class Dto {
      id!: string;
    }
    const validator = {
      async validate<T>(_s: unknown, input: unknown): Promise<ValidationResult<T>> {
        return { ok: true, value: input as T };
      },
    };
    const Queue = defineQueue({ name: 'f', schema: Dto, idempotency: true });
    const transport = new InMemoryTransport();
    const client = new QueueClient({
      transport,
      validator,
      logger: noopLogger,
      idempotencyStore: new RedisIdempotencyStore(fromIoredis(new RedisMock())),
    });
    const handler = vi.fn();
    await client.consume(Queue, handler);
    const envelope = await client.publish(Queue, { id: '1' });
    await transport.idle();
    await client.publishEnvelope('f', envelope);
    await transport.idle();
    expect(handler).toHaveBeenCalledTimes(1);
    await client.close();
  });
});

describe('fromNodeRedis', () => {
  it('translates to the node-redis object API', async () => {
    const data = new Map<string, string>();
    const calls: unknown[] = [];
    const client: NodeRedisLike = {
      set: async (key, value, options) => {
        calls.push(options);
        if (options.NX && data.has(key)) return null;
        data.set(key, value);
        return 'OK';
      },
      get: async (key) => data.get(key) ?? null,
      del: async (key) => (data.delete(key) ? 1 : 0),
    };
    const store = new RedisIdempotencyStore(fromNodeRedis(client));
    expect(await store.acquire('k', 500)).toBe('acquired');
    expect(await store.acquire('k', 500)).toBe('in-progress');
    await store.complete('k', 1_000);
    expect(await store.acquire('k', 500)).toBe('completed');
    expect(calls[0]).toEqual({ PX: 500, NX: true });
    expect(calls).toContainEqual({ PX: 1_000 });
  });
});

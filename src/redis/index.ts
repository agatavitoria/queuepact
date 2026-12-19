import type { IdempotencyStatus, IdempotencyStore } from '../core';

/**
 * Os quatro comandos que o store usa. Não depende de nenhum client específico:
 * use fromIoredis / fromNodeRedis ou implemente para o client que você já tem.
 */
export interface RedisCommands {
  /** SET key value PX ttl NX. Retorna true se gravou. */
  setIfAbsent(key: string, value: string, ttlMs: number): Promise<boolean>;
  /** SET key value PX ttl. */
  set(key: string, value: string, ttlMs: number): Promise<void>;
  get(key: string): Promise<string | null>;
  del(key: string): Promise<void>;
}

/** Formato mínimo de um client ioredis (ou compatível, como ioredis-mock). */
export interface IoredisLike {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  set(...args: any[]): Promise<unknown>;
  get(key: string): Promise<string | null>;
  del(key: string): Promise<unknown>;
}

/** Formato mínimo de um client node-redis v4+. */
export interface NodeRedisLike {
  set(key: string, value: string, options: { PX?: number; NX?: boolean }): Promise<unknown>;
  get(key: string): Promise<string | null>;
  del(key: string): Promise<unknown>;
}

export function fromIoredis(client: IoredisLike): RedisCommands {
  return {
    setIfAbsent: async (key, value, ttlMs) => (await client.set(key, value, 'PX', ttlMs, 'NX')) === 'OK',
    set: async (key, value, ttlMs) => {
      await client.set(key, value, 'PX', ttlMs);
    },
    get: (key) => client.get(key),
    del: async (key) => {
      await client.del(key);
    },
  };
}

export function fromNodeRedis(client: NodeRedisLike): RedisCommands {
  return {
    setIfAbsent: async (key, value, ttlMs) => (await client.set(key, value, { PX: ttlMs, NX: true })) === 'OK',
    set: async (key, value, ttlMs) => {
      await client.set(key, value, { PX: ttlMs });
    },
    get: (key) => client.get(key),
    del: async (key) => {
      await client.del(key);
    },
  };
}

export interface RedisIdempotencyStoreOptions {
  /** Prefixo das chaves no Redis. Padrão: "queuepact:idem:". */
  prefix?: string;
}

const IN_PROGRESS = 'in-progress';
const COMPLETED = 'completed';

/**
 * Store de idempotência em Redis. A reserva usa SET NX com expiração, então
 * se o processo morrer no meio, a chave é liberada sozinha depois de lockTtlMs.
 *
 * @example
 * new RedisIdempotencyStore(fromIoredis(new Redis(process.env.REDIS_URL)))
 */
export class RedisIdempotencyStore implements IdempotencyStore {
  private readonly prefix: string;

  constructor(
    private readonly redis: RedisCommands,
    options: RedisIdempotencyStoreOptions = {},
  ) {
    this.prefix = options.prefix ?? 'queuepact:idem:';
  }

  async acquire(key: string, lockTtlMs: number): Promise<IdempotencyStatus> {
    const redisKey = this.prefix + key;
    // Duas tentativas: cobre a corrida em que a chave expira entre o SET NX e o GET
    for (let attempt = 0; attempt < 2; attempt++) {
      if (await this.redis.setIfAbsent(redisKey, IN_PROGRESS, lockTtlMs)) return 'acquired';
      const current = await this.redis.get(redisKey);
      if (current === COMPLETED) return 'completed';
      if (current !== null) return 'in-progress';
    }
    return 'in-progress';
  }

  async complete(key: string, ttlMs: number): Promise<void> {
    await this.redis.set(this.prefix + key, COMPLETED, ttlMs);
  }

  async release(key: string): Promise<void> {
    const redisKey = this.prefix + key;
    if ((await this.redis.get(redisKey)) === IN_PROGRESS) await this.redis.del(redisKey);
  }
}

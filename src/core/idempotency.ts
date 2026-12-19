/**
 * Resultado da tentativa de reservar uma chave:
 * - acquired: ninguém processou ainda; esta instância pode processar.
 * - in-progress: outra instância está processando agora.
 * - completed: já foi processada com sucesso (duplicata).
 */
export type IdempotencyStatus = 'acquired' | 'in-progress' | 'completed';

/**
 * Armazena quais mensagens já foram processadas.
 * Implementações: InMemoryIdempotencyStore (testes / uma instância),
 * queuepact/redis e queuepact/postgres.
 */
export interface IdempotencyStore {
  /** Reserva a chave por `lockTtlMs` se ela estiver livre (ou com reserva expirada). */
  acquire(key: string, lockTtlMs: number): Promise<IdempotencyStatus>;
  /** Marca como concluída e lembra por `ttlMs`. */
  complete(key: string, ttlMs: number): Promise<void>;
  /** Libera a reserva (o handler falhou e a mensagem vai ser tentada de novo). */
  release(key: string): Promise<void>;
}

interface Entry {
  status: 'in-progress' | 'completed';
  expiresAt: number;
}

/**
 * Store em memória. Serve para testes e para serviços com uma única instância.
 * Com mais de uma instância, use Redis ou Postgres.
 */
export class InMemoryIdempotencyStore implements IdempotencyStore {
  private readonly entries = new Map<string, Entry>();

  constructor(private readonly now: () => number = Date.now) {}

  async acquire(key: string, lockTtlMs: number): Promise<IdempotencyStatus> {
    const current = this.entries.get(key);
    if (current && current.expiresAt > this.now()) {
      return current.status;
    }
    this.entries.set(key, { status: 'in-progress', expiresAt: this.now() + lockTtlMs });
    return 'acquired';
  }

  async complete(key: string, ttlMs: number): Promise<void> {
    this.entries.set(key, { status: 'completed', expiresAt: this.now() + ttlMs });
  }

  async release(key: string): Promise<void> {
    if (this.entries.get(key)?.status === 'in-progress') this.entries.delete(key);
  }

  /** Para testes: estado atual de uma chave. */
  peek(key: string): Entry | undefined {
    const entry = this.entries.get(key);
    return entry && entry.expiresAt > this.now() ? { ...entry } : undefined;
  }

  clear(): void {
    this.entries.clear();
  }
}

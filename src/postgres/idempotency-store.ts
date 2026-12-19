import type { IdempotencyStatus, IdempotencyStore } from '../core';
import { assertIdentifier, baseName, nowPlusMs, type SqlExecutor } from './sql';

export interface PostgresIdempotencyStoreOptions {
  /** Padrão: "queuepact_idempotency". Aceita "schema.tabela". */
  table?: string;
}

/**
 * Store de idempotência em Postgres.
 *
 * Além do uso normal (o core reserva, conclui e libera as chaves), permite o padrão inbox:
 * grave a conclusão na MESMA transação da sua escrita de negócio com `completeWith(tx, ...)`.
 * Assim, se o processo cair depois do commit e antes do ack, a reentrega é reconhecida como duplicata.
 */
export class PostgresIdempotencyStore implements IdempotencyStore {
  readonly table: string;

  constructor(
    private readonly db: SqlExecutor,
    options: PostgresIdempotencyStoreOptions = {},
  ) {
    this.table = assertIdentifier(options.table ?? 'queuepact_idempotency');
  }

  /** SQL de criação da tabela (use na sua migration). */
  static createTableSql(table = 'queuepact_idempotency'): string {
    assertIdentifier(table);
    return `
CREATE TABLE IF NOT EXISTS ${table} (
  key        text        PRIMARY KEY,
  status     text        NOT NULL CHECK (status IN ('in-progress', 'completed')),
  expires_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS ${baseName(table)}_expires_at_idx ON ${table} (expires_at);
`.trim();
  }

  /** Cria a tabela se não existir. Prefira rodar createTableSql() pela sua ferramenta de migration. */
  async ensureTable(): Promise<void> {
    for (const statement of PostgresIdempotencyStore.createTableSql(this.table)
      .split(';')
      .filter((s) => s.trim())) {
      await this.db.query(statement);
    }
  }

  async acquire(key: string, lockTtlMs: number): Promise<IdempotencyStatus> {
    for (let attempt = 0; attempt < 2; attempt++) {
      // Insere, ou "rouba" a chave se a reserva anterior expirou
      const inserted = await this.db.query(
        `INSERT INTO ${this.table} AS i (key, status, expires_at)
         VALUES ($1, 'in-progress', ${nowPlusMs('$2')})
         ON CONFLICT (key) DO UPDATE SET status = 'in-progress', expires_at = EXCLUDED.expires_at
         WHERE i.expires_at <= now()
         RETURNING key`,
        [key, lockTtlMs],
      );
      if (inserted.rows.length > 0) return 'acquired';

      const current = await this.db.query<{ status: string }>(
        `SELECT status FROM ${this.table} WHERE key = $1 AND expires_at > now()`,
        [key],
      );
      const status = current.rows[0]?.status;
      if (status === 'completed') return 'completed';
      if (status === 'in-progress') return 'in-progress';
      // A chave expirou entre o INSERT e o SELECT: tenta de novo
    }
    return 'in-progress';
  }

  async complete(key: string, ttlMs: number): Promise<void> {
    await this.completeWith(this.db, key, ttlMs);
  }

  /**
   * Marca como concluída usando o executor informado (ex.: a transação do seu handler).
   * É idempotente: o core chama complete() de novo depois, sem efeito colateral.
   */
  async completeWith(executor: SqlExecutor, key: string, ttlMs: number): Promise<void> {
    await executor.query(
      `INSERT INTO ${this.table} AS i (key, status, expires_at)
       VALUES ($1, 'completed', ${nowPlusMs('$2')})
       ON CONFLICT (key) DO UPDATE SET status = 'completed', expires_at = EXCLUDED.expires_at`,
      [key, ttlMs],
    );
  }

  async release(key: string): Promise<void> {
    await this.db.query(`DELETE FROM ${this.table} WHERE key = $1 AND status = 'in-progress'`, [key]);
  }

  /** Remove chaves expiradas. Rode periodicamente (ex.: cron diário). Retorna quantas removeu. */
  async purgeExpired(): Promise<number> {
    const result = await this.db.query<{ n: number }>(
      `WITH d AS (DELETE FROM ${this.table} WHERE expires_at <= now() RETURNING 1) SELECT count(*)::int AS n FROM d`,
    );
    return result.rows[0]?.n ?? 0;
  }
}

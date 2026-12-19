import {
  noopLogger,
  prepareMessage,
  serializeError,
  type Envelope,
  type Logger,
  type MessageValidator,
  type PublishOptions,
  type QueueClient,
  type QueueDefinition,
  type TransportPublishOptions,
} from '../core';
import { assertIdentifier, baseName, nowPlusMs, type SqlExecutor } from './sql';

const DEFAULT_TABLE = 'queuepact_outbox';

export interface PostgresOutboxOptions {
  validator: MessageValidator;
  /** Padrão: "queuepact_outbox". Aceita "schema.tabela". */
  table?: string;
}

/**
 * Lado de escrita do outbox: grava a mensagem na mesma transação da operação de negócio.
 * Se a transação der rollback, a mensagem some junto; se der commit, o OutboxRelay publica.
 * Isso elimina o caso "gravei no banco, mas caí antes de publicar".
 */
export class PostgresOutbox {
  readonly table: string;
  private readonly validator: MessageValidator;

  constructor(options: PostgresOutboxOptions) {
    this.table = assertIdentifier(options.table ?? DEFAULT_TABLE);
    this.validator = options.validator;
  }

  /** SQL de criação da tabela (use na sua migration). */
  static createTableSql(table = DEFAULT_TABLE): string {
    assertIdentifier(table);
    return `
CREATE TABLE IF NOT EXISTS ${table} (
  id                uuid        PRIMARY KEY,
  -- Ordem de gravação: created_at não serve, pois é igual para tudo que entra na mesma transação
  seq               bigint      GENERATED ALWAYS AS IDENTITY,
  queue             text        NOT NULL,
  envelope          jsonb       NOT NULL,
  transport_options jsonb       NOT NULL DEFAULT '{}'::jsonb,
  created_at        timestamptz NOT NULL DEFAULT now(),
  available_at      timestamptz NOT NULL DEFAULT now(),
  attempts          integer     NOT NULL DEFAULT 0,
  last_error        text,
  published_at      timestamptz
);
CREATE INDEX IF NOT EXISTS ${baseName(table)}_pending_idx ON ${table} (seq) WHERE published_at IS NULL;
`.trim();
  }

  /** Cria a tabela se não existir. Prefira rodar createTableSql() pela sua ferramenta de migration. */
  static async ensureTable(db: SqlExecutor, table = DEFAULT_TABLE): Promise<void> {
    for (const statement of PostgresOutbox.createTableSql(table)
      .split(';')
      .filter((s) => s.trim())) {
      await db.query(statement);
    }
  }

  /**
   * Valida o payload e grava a mensagem usando `tx` (a transação do seu código).
   * `delayMs` vira o horário a partir do qual o relay pode publicar.
   */
  async add<T>(
    tx: SqlExecutor,
    definition: QueueDefinition<T>,
    payload: T,
    options: PublishOptions = {},
  ): Promise<Envelope<T>> {
    const { envelope, transportOptions } = await prepareMessage(definition, payload, options, {
      validator: this.validator,
    });
    const { delayMs, ...rest } = transportOptions;
    await tx.query(
      `INSERT INTO ${this.table} (id, queue, envelope, transport_options, available_at)
       VALUES ($1, $2, $3::jsonb, $4::jsonb, ${nowPlusMs('$5')})`,
      [envelope.id, definition.name, JSON.stringify(envelope), JSON.stringify(rest), delayMs ?? 0],
    );
    return envelope;
  }
}

export interface OutboxRelayOptions {
  /** Conexão (pool) usada pelo relay. Não precisa ser transação: cada passo é um comando atômico. */
  db: SqlExecutor;
  /** Cliente usado para publicar (com instrumentação, checagem de tamanho e eventos). */
  client: QueueClient;
  table?: string;
  /** Mensagens por rodada. Padrão: 50. */
  batchSize?: number;
  /** Pausa quando não há nada para publicar. Padrão: 1000ms. */
  intervalMs?: number;
  /** Por quanto tempo uma linha fica reservada para este relay. Padrão: 30s. */
  lockMs?: number;
  /** Teto do backoff entre tentativas de uma linha que falhou. Padrão: 60s. */
  maxBackoffMs?: number;
  logger?: Logger;
}

interface OutboxRow {
  id: string;
  queue: string;
  envelope: Envelope<unknown> | string;
  transport_options: TransportPublishOptions | string;
  attempts: number;
  seq: string | number;
}

/**
 * Lado de leitura do outbox: busca mensagens pendentes e publica.
 * Várias instâncias podem rodar ao mesmo tempo (FOR UPDATE SKIP LOCKED evita publicar em dobro
 * na mesma rodada). Entre instâncias, a ordem não é garantida: para filas FIFO com ordem estrita,
 * rode um único relay.
 */
export class OutboxRelay {
  private readonly table: string;
  private readonly batchSize: number;
  private readonly intervalMs: number;
  private readonly lockMs: number;
  private readonly maxBackoffMs: number;
  private readonly logger: Logger;
  private running = false;
  private loop: Promise<void> = Promise.resolve();
  private wake?: () => void;

  constructor(private readonly options: OutboxRelayOptions) {
    this.table = assertIdentifier(options.table ?? DEFAULT_TABLE);
    this.batchSize = options.batchSize ?? 50;
    this.intervalMs = options.intervalMs ?? 1_000;
    this.lockMs = options.lockMs ?? 30_000;
    this.maxBackoffMs = options.maxBackoffMs ?? 60_000;
    this.logger = options.logger ?? noopLogger;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.loop = this.run();
  }

  /** Para o loop, esperando a rodada atual terminar. */
  async stop(): Promise<void> {
    this.running = false;
    this.wake?.();
    await this.loop;
  }

  /** Executa uma rodada. Retorna quantas mensagens tentou publicar. */
  async relayOnce(): Promise<number> {
    const { rows } = await this.options.db.query<OutboxRow>(
      `UPDATE ${this.table}
          SET available_at = ${nowPlusMs('$2')}, attempts = attempts + 1
        WHERE id IN (
          SELECT id FROM ${this.table}
           WHERE published_at IS NULL AND available_at <= now()
           ORDER BY seq
           LIMIT $1
           FOR UPDATE SKIP LOCKED
        )
      RETURNING id, seq, queue, envelope, transport_options, attempts`,
      [this.batchSize, this.lockMs],
    );
    // bigint chega como string no driver pg
    rows.sort((a, b) => Number(a.seq) - Number(b.seq));

    for (const row of rows) {
      const envelope = typeof row.envelope === 'string' ? JSON.parse(row.envelope) : row.envelope;
      const transportOptions =
        typeof row.transport_options === 'string' ? JSON.parse(row.transport_options) : row.transport_options;
      try {
        await this.options.client.publishEnvelope(row.queue, envelope, transportOptions);
        await this.options.db.query(`UPDATE ${this.table} SET published_at = now(), last_error = NULL WHERE id = $1`, [
          row.id,
        ]);
      } catch (error) {
        const backoffMs = Math.min(1_000 * 2 ** (row.attempts - 1), this.maxBackoffMs);
        const message = serializeError(error).message;
        this.logger.error('Falha ao publicar mensagem do outbox', {
          id: row.id,
          queue: row.queue,
          attempts: row.attempts,
          retryInMs: backoffMs,
          error: message,
        });
        await this.options.db.query(
          `UPDATE ${this.table} SET last_error = $2, available_at = ${nowPlusMs('$3')} WHERE id = $1`,
          [row.id, message, backoffMs],
        );
      }
    }
    return rows.length;
  }

  /** Remove mensagens publicadas há mais de `olderThanMs`. Retorna quantas removeu. */
  async purgePublished(olderThanMs: number): Promise<number> {
    const result = await this.options.db.query<{ n: number }>(
      `WITH d AS (
         DELETE FROM ${this.table}
          WHERE published_at IS NOT NULL AND published_at < now() - make_interval(secs => $1::double precision / 1000)
          RETURNING 1
       ) SELECT count(*)::int AS n FROM d`,
      [olderThanMs],
    );
    return result.rows[0]?.n ?? 0;
  }

  private async run(): Promise<void> {
    while (this.running) {
      let count = 0;
      try {
        count = await this.relayOnce();
      } catch (error) {
        this.logger.error('Erro na rodada do outbox relay', { error: serializeError(error).message });
      }
      // Lote cheio: provavelmente há mais pendentes, segue sem pausa
      if (count < this.batchSize && this.running) {
        await new Promise<void>((resolve) => {
          const timer = setTimeout(resolve, this.intervalMs);
          this.wake = () => {
            clearTimeout(timer);
            resolve();
          };
        });
      }
    }
  }
}

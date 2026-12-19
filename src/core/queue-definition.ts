import type { Envelope } from './envelope';
import type { Schema } from './schema';

export interface RetryPolicy {
  /** Total de tentativas, contando a primeira entrega. */
  maxAttempts: number;
  backoff: 'fixed' | 'exponential';
  /** Atraso antes da segunda tentativa. */
  initialDelayMs: number;
  /** Teto do atraso no backoff exponencial. */
  maxDelayMs: number;
}

export const DEFAULT_RETRY_POLICY: Readonly<RetryPolicy> = Object.freeze({
  maxAttempts: 3,
  backoff: 'exponential',
  initialDelayMs: 1_000,
  maxDelayMs: 60_000,
});

export interface IdempotencyOptions<T> {
  /**
   * Chave de deduplicação. Padrão: envelope.id.
   * Use um campo de negócio (ex.: pedidoId) quando o mesmo fato puder chegar em envelopes diferentes.
   */
  key?: (envelope: Envelope<unknown>, payload: T) => string;
  /** Por quanto tempo uma mensagem concluída é lembrada. Padrão: 24h. */
  ttlMs?: number;
  /**
   * Por quanto tempo a chave fica reservada enquanto o handler roda.
   * Deve ser maior que o tempo do handler. Padrão: timeoutMs + 30s, ou 5 minutos.
   */
  lockTtlMs?: number;
}

export interface IdempotencyConfig<T> {
  readonly key: ((envelope: Envelope<unknown>, payload: T) => string) | null;
  readonly ttlMs: number;
  readonly lockTtlMs: number;
}

/** Converte o payload de uma versão para a seguinte (v → v+1). */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type Upcaster = (payload: any) => unknown;

export interface QueueDefinition<T> {
  readonly name: string;
  /** Versão atual do contrato (a que este código publica). */
  readonly version: number;
  /** Versão mais antiga aceita no consumo. Abaixo dela, a mensagem vai para a DLQ. */
  readonly minVersion: number;
  /** Conversores de versões antigas: upcasters[1] converte v1 → v2, e assim por diante. */
  readonly upcasters: Readonly<Record<number, Upcaster>>;
  readonly schema: Schema<T>;
  readonly retry: Readonly<RetryPolicy>;
  /** Nome da fila de dead letter, ou null para descartar mensagens que falharam. */
  readonly deadLetterQueue: string | null;
  /** Fila FIFO: exige groupId na publicação e usa o id do envelope como deduplicação. */
  readonly fifo: boolean;
  /** Tempo máximo do handler. null = sem limite. */
  readonly timeoutMs: number | null;
  /** Idempotência no consumo, ou null se desativada. */
  readonly idempotency: IdempotencyConfig<T> | null;
  /** Se true, envelope com `type` diferente do nome da fila vai para a DLQ. Se false, só gera warning. */
  readonly strictType: boolean;
}

export interface DefineQueueOptions<T> {
  name: string;
  schema: Schema<T>;
  version?: number;
  /** Versão mais antiga aceita. Padrão: 1. */
  minVersion?: number;
  upcasters?: Record<number, Upcaster>;
  retry?: Partial<RetryPolicy>;
  /**
   * true (padrão): usa `<name>-dlq`.
   * string: nome da fila de dead letter.
   * false: mensagens que falharem são descartadas (com log de erro).
   */
  deadLetter?: boolean | string;
  fifo?: boolean;
  timeoutMs?: number;
  /** true usa as opções padrão. Exige um IdempotencyStore no QueueClient. */
  idempotency?: boolean | IdempotencyOptions<T>;
  strictType?: boolean;
}

/** Tipo do payload de uma definição de fila. */
export type PayloadOf<Q> = Q extends QueueDefinition<infer T> ? T : never;

const DEFAULT_IDEMPOTENCY_TTL_MS = 24 * 60 * 60 * 1000;
const DEFAULT_LOCK_TTL_MS = 5 * 60 * 1000;

/**
 * Define o contrato de uma fila: nome, DTO, versão e políticas.
 * Produtor e consumidor importam a mesma definição.
 */
export function defineQueue<T>(options: DefineQueueOptions<T>): QueueDefinition<T> {
  const name = options.name?.trim();
  if (!name) {
    throw new Error('defineQueue: "name" é obrigatório');
  }
  const fail = (message: string): never => {
    throw new Error(`defineQueue(${name}): ${message}`);
  };
  if (!options.schema) fail('"schema" é obrigatório');

  const retry: RetryPolicy = { ...DEFAULT_RETRY_POLICY, ...options.retry };
  if (!Number.isInteger(retry.maxAttempts) || retry.maxAttempts < 1) {
    fail('retry.maxAttempts deve ser um inteiro >= 1');
  }
  if (retry.initialDelayMs < 0 || retry.maxDelayMs < 0) {
    fail('atrasos de retry não podem ser negativos');
  }

  const version = options.version ?? 1;
  const minVersion = options.minVersion ?? 1;
  if (!Number.isInteger(version) || version < 1) fail('"version" deve ser um inteiro >= 1');
  if (!Number.isInteger(minVersion) || minVersion < 1 || minVersion > version) {
    fail('"minVersion" deve ser um inteiro entre 1 e "version"');
  }
  const upcasters = { ...options.upcasters };
  for (const key of Object.keys(upcasters)) {
    const from = Number(key);
    if (!Number.isInteger(from) || from < 1 || from >= version) {
      fail(`upcaster "${key}" inválido: as chaves devem ir de 1 até ${version - 1}`);
    }
    if (typeof upcasters[from] !== 'function') fail(`upcaster "${key}" deve ser uma função`);
  }

  if (options.timeoutMs !== undefined && (!Number.isFinite(options.timeoutMs) || options.timeoutMs <= 0)) {
    fail('"timeoutMs" deve ser maior que zero');
  }
  const timeoutMs = options.timeoutMs ?? null;

  const deadLetter = options.deadLetter ?? true;
  const deadLetterQueue = deadLetter === false ? null : typeof deadLetter === 'string' ? deadLetter : `${name}-dlq`;

  let idempotency: IdempotencyConfig<T> | null = null;
  if (options.idempotency) {
    const opts: IdempotencyOptions<T> = options.idempotency === true ? {} : options.idempotency;
    const lockTtlMs = opts.lockTtlMs ?? (timeoutMs !== null ? timeoutMs + 30_000 : DEFAULT_LOCK_TTL_MS);
    if (timeoutMs !== null && lockTtlMs <= timeoutMs) {
      fail('idempotency.lockTtlMs deve ser maior que timeoutMs');
    }
    idempotency = Object.freeze({
      key: opts.key ?? null,
      ttlMs: opts.ttlMs ?? DEFAULT_IDEMPOTENCY_TTL_MS,
      lockTtlMs,
    });
  }

  return Object.freeze({
    name,
    version,
    minVersion,
    upcasters: Object.freeze(upcasters),
    schema: options.schema,
    retry: Object.freeze(retry),
    deadLetterQueue,
    fifo: options.fifo ?? false,
    timeoutMs,
    idempotency,
    strictType: options.strictType ?? false,
  });
}

/**
 * Atraso antes da próxima tentativa, dado o número da tentativa que acabou de falhar (1 = primeira).
 */
export function computeRetryDelay(policy: Readonly<RetryPolicy>, failedAttempt: number): number {
  if (policy.backoff === 'fixed') {
    return policy.initialDelayMs;
  }
  const exponent = Math.max(0, failedAttempt - 1);
  return Math.min(policy.initialDelayMs * 2 ** exponent, policy.maxDelayMs);
}

/**
 * Converte o payload de `fromVersion` até a versão atual aplicando os upcasters em sequência.
 * Versões sem upcaster passam o payload adiante sem mudança.
 */
export function upcastPayload<T>(definition: QueueDefinition<T>, fromVersion: number, payload: unknown): unknown {
  let current = payload;
  for (let v = fromVersion; v < definition.version; v++) {
    const upcaster = definition.upcasters[v];
    if (upcaster) current = upcaster(current);
  }
  return current;
}

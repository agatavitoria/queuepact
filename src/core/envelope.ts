import { randomUUID } from 'node:crypto';
import { InvalidEnvelopeError } from './errors';

/** Formato padrão de toda mensagem que trafega pelas filas. */
export interface Envelope<T = unknown> {
  /** Id único da mensagem. Chave padrão de idempotência. */
  id: string;
  /** Nome da fila/evento (QueueDefinition.name). */
  type: string;
  /** Versão do contrato (QueueDefinition.version). */
  version: number;
  /** ISO 8601. */
  occurredAt: string;
  /** Id para rastrear um fluxo inteiro entre serviços. */
  correlationId?: string;
  /** Id da mensagem que causou esta (quando publicada dentro de um handler). */
  causationId?: string;
  /** Metadados livres. Também carregam contexto de tracing (ex.: traceparent). */
  headers?: Record<string, string>;
  payload: T;
}

export interface CreateEnvelopeInput<T> {
  type: string;
  version: number;
  payload: T;
  correlationId?: string;
  causationId?: string;
  headers?: Record<string, string>;
  id?: string;
  occurredAt?: Date;
}

export function createEnvelope<T>(input: CreateEnvelopeInput<T>): Envelope<T> {
  const envelope: Envelope<T> = {
    id: input.id ?? randomUUID(),
    type: input.type,
    version: input.version,
    occurredAt: (input.occurredAt ?? new Date()).toISOString(),
    payload: input.payload,
  };
  if (input.correlationId !== undefined) envelope.correlationId = input.correlationId;
  if (input.causationId !== undefined) envelope.causationId = input.causationId;
  if (input.headers && Object.keys(input.headers).length > 0) envelope.headers = { ...input.headers };
  return envelope;
}

export function serializeEnvelope(envelope: Envelope): string {
  return JSON.stringify(envelope);
}

/** Converte o corpo cru da mensagem em envelope. Lança InvalidEnvelopeError se o formato estiver errado. */
export function parseEnvelope(body: string): Envelope<unknown> {
  let data: unknown;
  try {
    data = JSON.parse(body);
  } catch (error) {
    throw new InvalidEnvelopeError('Corpo da mensagem não é um JSON válido', { cause: error });
  }

  if (data === null || typeof data !== 'object' || Array.isArray(data)) {
    throw new InvalidEnvelopeError('Envelope deve ser um objeto JSON');
  }
  const e = data as Record<string, unknown>;

  const problems: string[] = [];
  if (typeof e.id !== 'string' || !e.id) problems.push('id');
  if (typeof e.type !== 'string' || !e.type) problems.push('type');
  if (typeof e.version !== 'number' || !Number.isInteger(e.version)) problems.push('version');
  if (typeof e.occurredAt !== 'string') problems.push('occurredAt');
  if (!('payload' in e)) problems.push('payload');
  if (e.correlationId !== undefined && typeof e.correlationId !== 'string') problems.push('correlationId');
  if (e.causationId !== undefined && typeof e.causationId !== 'string') problems.push('causationId');
  if (
    e.headers !== undefined &&
    (e.headers === null ||
      typeof e.headers !== 'object' ||
      Array.isArray(e.headers) ||
      Object.values(e.headers).some((v) => typeof v !== 'string'))
  ) {
    problems.push('headers');
  }

  if (problems.length > 0) {
    throw new InvalidEnvelopeError(`Envelope inválido, campos com problema: ${problems.join(', ')}`);
  }
  return e as unknown as Envelope<unknown>;
}

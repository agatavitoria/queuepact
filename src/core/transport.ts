import type { SerializedError } from './errors';
import type { ValidationIssue } from './validator';

/**
 * Contrato que cada broker implementa (SQS, RabbitMQ, Kafka, memória...).
 * O transport só cuida da mecânica do broker: enviar, receber, confirmar,
 * reagendar e mover para a DLQ. Quem decide o que fazer com cada mensagem é o core.
 */
export interface QueueTransport {
  /** Tamanho máximo aceito pelo broker (corpo + atributos), em bytes. O core valida antes de publicar. */
  readonly maxMessageBytes?: number;

  publish(queue: string, body: string, options?: TransportPublishOptions): Promise<void>;

  /**
   * Publicação em lote (opcional). Deve publicar todas ou lançar BatchPublishError
   * indicando quais entradas falharam. Sem ela, o core publica uma a uma.
   */
  publishBatch?(queue: string, entries: TransportBatchEntry[]): Promise<void>;

  subscribe(queue: string, handler: TransportMessageHandler, options: TransportSubscribeOptions): Promise<Subscription>;

  /**
   * Recebe um lote de mensagens sem assinatura contínua (opcional).
   * Usado pelo redrive da DLQ. Mensagens recebidas assim não podem ir para DLQ.
   */
  receive?(queue: string, options: TransportReceiveOptions): Promise<IncomingMessage[]>;

  /** Para todas as assinaturas e libera recursos. */
  close(): Promise<void>;
}

export interface TransportPublishOptions {
  delayMs?: number;
  /** Grupo de ordenação (FIFO). */
  groupId?: string;
  /** Chave de deduplicação (FIFO). */
  deduplicationId?: string;
  /** Metadados que o broker carrega fora do corpo, quando suportado. */
  attributes?: Record<string, string>;
}

export interface TransportBatchEntry {
  body: string;
  options?: TransportPublishOptions;
}

export interface TransportSubscribeOptions {
  /** Máximo de mensagens processadas ao mesmo tempo. */
  concurrency: number;
  /** Fila de dead letter, ou null quando a definição desativa a DLQ. */
  deadLetterQueue: string | null;
  /** Erros do próprio transport (receber mensagens, estender visibilidade...). */
  onError?: (error: unknown, phase: TransportErrorPhase) => void;
}

export type TransportErrorPhase = 'receive' | 'heartbeat' | 'settle';

export interface TransportReceiveOptions {
  maxMessages: number;
  /** Quanto tempo esperar por mensagens antes de devolver lista vazia. */
  waitTimeMs?: number;
}

export type TransportMessageHandler = (message: IncomingMessage) => Promise<void>;

/** Mensagem recebida, com as operações para finalizá-la. Chame exatamente uma delas. */
export interface IncomingMessage {
  readonly id: string;
  readonly body: string;
  /** Número da entrega atual, começando em 1. */
  readonly attempt: number;
  /** Grupo de ordenação (FIFO), quando houver. */
  readonly groupId?: string;
  /** Processada com sucesso: remove da fila. */
  ack(): Promise<void>;
  /** Devolve para a fila para nova tentativa depois de `delayMs`. */
  retry(delayMs: number): Promise<void>;
  /** Move para a fila de dead letter configurada e remove da original. */
  deadLetter(info: DeadLetterInfo): Promise<void>;
}

export interface Subscription {
  /** Para de buscar mensagens novas e espera as que estão em processamento terminarem. */
  close(): Promise<void>;
}

export type DeadLetterReason =
  'invalid-envelope' | 'unexpected-type' | 'unsupported-version' | 'validation' | 'non-retryable' | 'max-attempts';

export interface DeadLetterInfo {
  reason: DeadLetterReason;
  error: SerializedError;
  issues?: ValidationIssue[];
}

/** Corpo gravado na DLQ. Mantém a mensagem original e o motivo da falha. */
export interface DeadLetterRecord {
  sourceQueue: string;
  messageId: string;
  attempt: number;
  failedAt: string;
  reason: DeadLetterReason;
  error: SerializedError;
  issues?: ValidationIssue[];
  groupId?: string;
  /** Corpo original: objeto, se era JSON, ou string crua. */
  original: unknown;
}

/** Helper para transports montarem o corpo da mensagem de DLQ de forma padronizada. */
export function buildDeadLetterBody(
  sourceQueue: string,
  message: Pick<IncomingMessage, 'id' | 'body' | 'attempt' | 'groupId'>,
  info: DeadLetterInfo,
): string {
  let original: unknown = message.body;
  try {
    original = JSON.parse(message.body);
  } catch {
    // mantém a string crua
  }
  const record: DeadLetterRecord = {
    sourceQueue,
    messageId: message.id,
    attempt: message.attempt,
    failedAt: new Date().toISOString(),
    reason: info.reason,
    error: info.error,
    ...(info.issues ? { issues: info.issues } : {}),
    ...(message.groupId ? { groupId: message.groupId } : {}),
    original,
  };
  return JSON.stringify(record);
}

/** Tamanho que a mensagem ocupa no broker: corpo + nomes e valores dos atributos, em UTF-8. */
export function measureMessageBytes(body: string, attributes?: Record<string, string>): number {
  let size = Buffer.byteLength(body, 'utf8');
  for (const [key, value] of Object.entries(attributes ?? {})) {
    size += Buffer.byteLength(key, 'utf8') + Buffer.byteLength(value, 'utf8');
  }
  return size;
}

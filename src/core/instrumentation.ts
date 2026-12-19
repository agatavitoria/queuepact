import diagnosticsChannel from 'node:diagnostics_channel';
import type { Envelope } from './envelope';
import { serializeError, type SerializedError } from './errors';
import type { Logger } from './logger';
import type { DeadLetterReason, TransportErrorPhase } from './transport';

/** Nome do canal do `node:diagnostics_channel` onde todos os eventos são publicados. */
export const DIAGNOSTICS_CHANNEL_NAME = 'queuepact:event';

export interface PublishInfo {
  queue: string;
  /**
   * Envelopes que serão publicados (1 no publish simples, N no publishBatch).
   * Os headers podem ser alterados aqui: o corpo só é serializado depois dos wrappers.
   */
  envelopes: Envelope<unknown>[];
}

export interface ProcessInfo {
  queue: string;
  /** Id da mensagem no broker. */
  messageId: string;
  attempt: number;
  /** null quando o corpo não é um envelope válido. */
  envelope: Envelope<unknown> | null;
}

export type ProcessOutcome = 'processed' | 'retry' | 'dead-letter' | 'discarded' | 'duplicate' | 'deferred';

export interface ProcessResult {
  outcome: ProcessOutcome;
  reason?: DeadLetterReason | 'in-progress' | 'newer-version';
  error?: SerializedError;
}

/** Eventos emitidos pelo QueueClient. Pensados para virar métricas e logs. */
export type QueueEvent =
  | { type: 'published'; queue: string; envelopeIds: string[]; durationMs: number }
  | { type: 'publish-failed'; queue: string; count: number; durationMs: number; error: SerializedError }
  | {
      type: 'processed';
      queue: string;
      messageId: string;
      envelopeId: string;
      attempt: number;
      durationMs: number;
      /** Tempo entre a publicação (occurredAt) e o fim do processamento. */
      ageMs: number;
    }
  | {
      type: 'retry-scheduled';
      queue: string;
      messageId: string;
      envelopeId?: string;
      attempt: number;
      delayMs: number;
      durationMs: number;
      error: SerializedError;
    }
  | {
      type: 'dead-lettered';
      queue: string;
      messageId: string;
      envelopeId?: string;
      attempt: number;
      reason: DeadLetterReason;
      /** null quando a fila não tem DLQ e a mensagem foi descartada. */
      deadLetterQueue: string | null;
      durationMs: number;
      error: SerializedError;
    }
  | {
      type: 'duplicate-skipped';
      queue: string;
      messageId: string;
      envelopeId: string;
      idempotencyKey: string;
      durationMs: number;
    }
  | {
      type: 'deferred';
      queue: string;
      messageId: string;
      envelopeId: string;
      reason: 'in-progress' | 'newer-version';
      delayMs: number;
    }
  | { type: 'transport-error'; queue: string; phase: TransportErrorPhase; error: SerializedError };

export type QueueEventType = QueueEvent['type'];

/**
 * Ponto de extensão de observabilidade, sem depender de nenhuma biblioteca.
 * - wrapPublish / wrapProcess: envolvem a operação (abrir/fechar spans, injetar e extrair contexto).
 * - onEvent: recebe os eventos (métricas, logs, auditoria).
 * Vários podem ser registrados; os wrappers são aninhados na ordem da lista (o primeiro fica por fora).
 */
export interface QueueInstrumentation {
  wrapPublish?(info: PublishInfo, next: () => Promise<void>): Promise<void>;
  wrapProcess?(info: ProcessInfo, next: () => Promise<ProcessResult>): Promise<ProcessResult>;
  onEvent?(event: QueueEvent): void;
}

const channel = diagnosticsChannel.channel(DIAGNOSTICS_CHANNEL_NAME);

/** Uso interno: aplica a lista de instrumentações com isolamento de erros. */
export class InstrumentationRunner {
  constructor(
    private readonly instrumentations: QueueInstrumentation[],
    private readonly logger: Logger,
    private readonly useDiagnosticsChannel: boolean,
  ) {}

  wrapPublish(info: PublishInfo, operation: () => Promise<void>): Promise<void> {
    return this.instrumentations.reduceRight<() => Promise<void>>((next, instrumentation) => {
      if (!instrumentation.wrapPublish) return next;
      return () => instrumentation.wrapPublish!(info, next);
    }, operation)();
  }

  wrapProcess(info: ProcessInfo, operation: () => Promise<ProcessResult>): Promise<ProcessResult> {
    return this.instrumentations.reduceRight<() => Promise<ProcessResult>>((next, instrumentation) => {
      if (!instrumentation.wrapProcess) return next;
      return () => instrumentation.wrapProcess!(info, next);
    }, operation)();
  }

  /** Erros em listeners nunca afetam o processamento da mensagem. */
  emit(event: QueueEvent): void {
    for (const instrumentation of this.instrumentations) {
      if (!instrumentation.onEvent) continue;
      try {
        instrumentation.onEvent(event);
      } catch (error) {
        this.logger.warn('Erro em instrumentation.onEvent (ignorado)', {
          event: event.type,
          error: serializeError(error).message,
        });
      }
    }
    if (this.useDiagnosticsChannel && channel.hasSubscribers) {
      channel.publish(event);
    }
  }
}

/**
 * Interface mínima para gravar métricas. Adapte para prom-client, StatsD, Datadog,
 * OpenTelemetry ou qualquer outro com poucas linhas.
 */
export interface MetricsRecorder {
  counter(name: string, value: number, attributes: Record<string, string>): void;
  histogram(name: string, value: number, attributes: Record<string, string>): void;
}

export interface MetricsInstrumentationOptions {
  /** Prefixo dos nomes das métricas. Padrão: "queuepact". */
  prefix?: string;
}

/**
 * Transforma os eventos em métricas padronizadas:
 * - {prefix}_published_total / _publish_failures_total / _publish_duration_ms
 * - {prefix}_processed_total{outcome} / _process_duration_ms{outcome}
 * - {prefix}_message_age_ms (latência ponta a ponta)
 * - {prefix}_retries_total / _dead_letters_total{reason} / _duplicates_total / _deferred_total{reason}
 * - {prefix}_transport_errors_total{phase}
 */
export function createMetricsInstrumentation(
  recorder: MetricsRecorder,
  options: MetricsInstrumentationOptions = {},
): QueueInstrumentation {
  const p = options.prefix ?? 'queuepact';
  return {
    onEvent(event) {
      const queue = event.queue;
      switch (event.type) {
        case 'published':
          recorder.counter(`${p}_published_total`, event.envelopeIds.length, { queue });
          recorder.histogram(`${p}_publish_duration_ms`, event.durationMs, { queue });
          break;
        case 'publish-failed':
          recorder.counter(`${p}_publish_failures_total`, event.count, { queue });
          recorder.histogram(`${p}_publish_duration_ms`, event.durationMs, { queue });
          break;
        case 'processed':
          recorder.counter(`${p}_processed_total`, 1, { queue, outcome: 'processed' });
          recorder.histogram(`${p}_process_duration_ms`, event.durationMs, { queue, outcome: 'processed' });
          recorder.histogram(`${p}_message_age_ms`, event.ageMs, { queue });
          break;
        case 'retry-scheduled':
          recorder.counter(`${p}_processed_total`, 1, { queue, outcome: 'retry' });
          recorder.counter(`${p}_retries_total`, 1, { queue });
          recorder.histogram(`${p}_process_duration_ms`, event.durationMs, { queue, outcome: 'retry' });
          break;
        case 'dead-lettered': {
          const outcome = event.deadLetterQueue === null ? 'discarded' : 'dead-letter';
          recorder.counter(`${p}_processed_total`, 1, { queue, outcome });
          recorder.counter(`${p}_dead_letters_total`, 1, { queue, reason: event.reason });
          recorder.histogram(`${p}_process_duration_ms`, event.durationMs, { queue, outcome });
          break;
        }
        case 'duplicate-skipped':
          recorder.counter(`${p}_processed_total`, 1, { queue, outcome: 'duplicate' });
          recorder.counter(`${p}_duplicates_total`, 1, { queue });
          break;
        case 'deferred':
          recorder.counter(`${p}_deferred_total`, 1, { queue, reason: event.reason });
          break;
        case 'transport-error':
          recorder.counter(`${p}_transport_errors_total`, 1, { queue, phase: event.phase });
          break;
      }
    },
  };
}

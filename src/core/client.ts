import { performance } from 'node:perf_hooks';
import { getCurrentMessageContext, runWithMessageContext, type MessageContext } from './context';
import { createEnvelope, parseEnvelope, serializeEnvelope, type Envelope } from './envelope';
import {
  BatchPublishError,
  HandlerTimeoutError,
  MessageTooLargeError,
  MessageValidationError,
  NonRetryableError,
  serializeError,
  type SerializedError,
} from './errors';
import type { IdempotencyStore } from './idempotency';
import { InstrumentationRunner, type ProcessResult, type QueueInstrumentation } from './instrumentation';
import { consoleLogger, type Logger } from './logger';
import { computeRetryDelay, upcastPayload, type QueueDefinition } from './queue-definition';
import {
  measureMessageBytes,
  type DeadLetterInfo,
  type IncomingMessage,
  type QueueTransport,
  type Subscription,
  type TransportErrorPhase,
  type TransportPublishOptions,
} from './transport';
import type { MessageValidator, ValidationIssue } from './validator';

export interface QueueClientOptions {
  transport: QueueTransport;
  validator: MessageValidator;
  logger?: Logger;
  /** Valida o payload antes de publicar. Padrão: true. */
  validateOnPublish?: boolean;
  /** Concorrência padrão dos consumidores. Padrão: 10. */
  defaultConcurrency?: number;
  /** Instrumentações de observabilidade (métricas, tracing, logs). */
  instrumentation?: QueueInstrumentation[];
  /** Publica os eventos também no `node:diagnostics_channel` "queuepact:event". Padrão: true. */
  diagnosticsChannel?: boolean;
  /** Obrigatório se alguma fila consumida tiver `idempotency`. */
  idempotencyStore?: IdempotencyStore;
  /** Tempo máximo que o close() espera as mensagens em andamento. Padrão: 30s. */
  shutdownTimeoutMs?: number;
}

export interface PublishOptions {
  /** Padrão: herdado da mensagem em processamento (dentro de um handler), se houver. */
  correlationId?: string;
  /** Padrão: id da mensagem em processamento (dentro de um handler), se houver. */
  causationId?: string;
  headers?: Record<string, string>;
  delayMs?: number;
  /** Obrigatório para filas FIFO. */
  groupId?: string;
}

export interface ConsumeOptions {
  concurrency?: number;
}

export interface CloseOptions {
  /** Sobrescreve o shutdownTimeoutMs do cliente. */
  timeoutMs?: number;
}

export type ConsumeHandler<T> = (payload: T, context: MessageContext) => Promise<void> | void;

export interface PreparedMessage<T> {
  envelope: Envelope<T>;
  transportOptions: TransportPublishOptions;
}

export interface PrepareMessageOptions {
  validator: MessageValidator;
  /** Padrão: true. */
  validate?: boolean;
}

/**
 * Valida o payload e monta o envelope + opções de transporte, sem publicar.
 * É o que o QueueClient usa internamente; exportado para cenários como outbox.
 * Lança MessageValidationError se o payload for inválido.
 */
export async function prepareMessage<T>(
  definition: QueueDefinition<T>,
  payload: T,
  options: PublishOptions,
  prepareOptions: PrepareMessageOptions,
): Promise<PreparedMessage<T>> {
  if (definition.fifo && !options.groupId) {
    throw new Error(`A fila FIFO "${definition.name}" exige "groupId" na publicação`);
  }

  let value: T = payload;
  if (prepareOptions.validate ?? true) {
    const result = await prepareOptions.validator.validate(definition.schema, payload);
    if (!result.ok) throw new MessageValidationError(definition.name, result.issues);
    value = result.value;
  }

  // Dentro de um handler, a nova mensagem herda o fluxo da mensagem atual
  const parent = getCurrentMessageContext()?.envelope;
  const envelope = createEnvelope({
    type: definition.name,
    version: definition.version,
    payload: value,
    correlationId: options.correlationId ?? parent?.correlationId ?? parent?.id,
    causationId: options.causationId ?? parent?.id,
    headers: options.headers,
  });

  return {
    envelope,
    transportOptions: {
      delayMs: options.delayMs,
      groupId: options.groupId,
      deduplicationId: definition.fifo ? envelope.id : undefined,
      attributes: { type: envelope.type, version: String(envelope.version) },
    },
  };
}

/**
 * Ponto de entrada do pacote: publica e consome mensagens a partir das definições de fila,
 * aplicando validação, envelope, idempotência, retry, dead letter e instrumentação.
 */
export class QueueClient {
  private readonly transport: QueueTransport;
  private readonly validator: MessageValidator;
  private readonly logger: Logger;
  private readonly validateOnPublish: boolean;
  private readonly defaultConcurrency: number;
  private readonly idempotencyStore?: IdempotencyStore;
  private readonly shutdownTimeoutMs: number;
  private readonly instrumentation: InstrumentationRunner;
  private readonly subscriptions = new Set<Subscription>();
  private readonly inFlight = new Set<AbortController>();
  private closed = false;

  constructor(options: QueueClientOptions) {
    this.transport = options.transport;
    this.validator = options.validator;
    this.logger = options.logger ?? consoleLogger;
    this.validateOnPublish = options.validateOnPublish ?? true;
    this.defaultConcurrency = options.defaultConcurrency ?? 10;
    this.idempotencyStore = options.idempotencyStore;
    this.shutdownTimeoutMs = options.shutdownTimeoutMs ?? 30_000;
    this.instrumentation = new InstrumentationRunner(
      options.instrumentation ?? [],
      this.logger,
      options.diagnosticsChannel ?? true,
    );
  }

  /**
   * Valida o payload contra o DTO da fila e publica.
   * Lança MessageValidationError se o payload for inválido: o erro aparece no produtor, não na fila.
   */
  async publish<T>(definition: QueueDefinition<T>, payload: T, options: PublishOptions = {}): Promise<Envelope<T>> {
    this.assertOpen();
    const prepared = await prepareMessage(definition, payload, options, {
      validator: this.validator,
      validate: this.validateOnPublish,
    });
    await this.send(definition.name, [prepared]);
    return prepared.envelope;
  }

  /**
   * Publica várias mensagens da mesma fila. Valida todas antes de enviar qualquer uma:
   * se alguma for inválida, nada é publicado (MessageValidationError com o índice no caminho).
   */
  async publishBatch<T>(
    definition: QueueDefinition<T>,
    payloads: T[],
    options: PublishOptions = {},
  ): Promise<Envelope<T>[]> {
    this.assertOpen();
    if (payloads.length === 0) return [];

    const prepared: PreparedMessage<T>[] = [];
    const issues: ValidationIssue[] = [];
    for (const [index, payload] of payloads.entries()) {
      try {
        prepared.push(
          await prepareMessage(definition, payload, options, {
            validator: this.validator,
            validate: this.validateOnPublish,
          }),
        );
      } catch (error) {
        if (!(error instanceof MessageValidationError)) throw error;
        issues.push(...error.issues.map((i) => ({ ...i, path: i.path ? `[${index}].${i.path}` : `[${index}]` })));
      }
    }
    if (issues.length > 0) throw new MessageValidationError(definition.name, issues);

    await this.send(definition.name, prepared);
    return prepared.map((p) => p.envelope);
  }

  /**
   * Uso avançado: publica um envelope já montado (ex.: relay de outbox), com instrumentação,
   * checagem de tamanho e eventos. Não valida o payload.
   */
  async publishEnvelope(
    queue: string,
    envelope: Envelope<unknown>,
    transportOptions: TransportPublishOptions = {},
  ): Promise<void> {
    this.assertOpen();
    await this.send(queue, [{ envelope, transportOptions }]);
  }

  /**
   * Registra um consumidor. O handler recebe o payload já validado e convertido para o DTO.
   * - Envelope quebrado, tipo/versão não suportados ou payload inválido: DLQ direto (sem retry).
   * - Handler lança erro ou estoura timeoutMs: retry com backoff até maxAttempts, depois DLQ.
   * - Handler lança NonRetryableError: DLQ imediatamente.
   * - Com idempotência: duplicatas já concluídas são confirmadas sem rodar o handler.
   */
  async consume<T>(
    definition: QueueDefinition<T>,
    handler: ConsumeHandler<T>,
    options: ConsumeOptions = {},
  ): Promise<Subscription> {
    this.assertOpen();

    const concurrency = options.concurrency ?? this.defaultConcurrency;
    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new Error('consume: "concurrency" deve ser um inteiro >= 1');
    }
    if (definition.idempotency && !this.idempotencyStore) {
      throw new Error(
        `A fila "${definition.name}" usa idempotência, mas o QueueClient não tem "idempotencyStore" configurado`,
      );
    }

    const subscription = await this.transport.subscribe(
      definition.name,
      (message) => this.handleMessage(definition, handler, message),
      {
        concurrency,
        deadLetterQueue: definition.deadLetterQueue,
        onError: (error, phase) => this.onTransportError(definition.name, error, phase),
      },
    );

    const tracked: Subscription = {
      close: async () => {
        this.subscriptions.delete(tracked);
        await subscription.close();
      },
    };
    this.subscriptions.add(tracked);
    this.logger.info('Consumidor registrado', { queue: definition.name, concurrency });
    return tracked;
  }

  /**
   * Para de consumir, espera as mensagens em andamento (até o timeout) e fecha o transport.
   * Se o timeout estourar, os handlers recebem abort no `ctx.signal` e o fechamento continua.
   */
  async close(options: CloseOptions = {}): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    const timeoutMs = options.timeoutMs ?? this.shutdownTimeoutMs;

    const drain = Promise.all([...this.subscriptions].map((s) => s.close()));
    let timer: NodeJS.Timeout | undefined;
    const timedOut = await Promise.race([
      drain.then(() => false),
      new Promise<boolean>((resolve) => {
        timer = setTimeout(() => resolve(true), timeoutMs);
      }),
    ]);
    clearTimeout(timer);

    if (timedOut) {
      this.logger.error('Tempo de desligamento esgotado com mensagens em andamento', {
        timeoutMs,
        inFlight: this.inFlight.size,
      });
      for (const controller of this.inFlight) controller.abort(new Error('QueueClient fechado'));
    }
    await this.transport.close();
  }

  // ---------------------------------------------------------------------------
  // Publicação
  // ---------------------------------------------------------------------------

  private async send(queue: string, messages: PreparedMessage<unknown>[]): Promise<void> {
    const started = performance.now();
    const envelopes = messages.map((m) => m.envelope);

    try {
      await this.instrumentation.wrapPublish({ queue, envelopes }, async () => {
        // Serializa só agora: os wrappers podem ter adicionado headers (ex.: traceparent)
        const entries = messages.map((m) => ({ body: serializeEnvelope(m.envelope), options: m.transportOptions }));
        this.assertSize(queue, entries);

        if (entries.length === 1) {
          await this.transport.publish(queue, entries[0].body, entries[0].options);
        } else if (this.transport.publishBatch) {
          await this.transport.publishBatch(queue, entries);
        } else {
          await this.publishSequentially(queue, entries);
        }
      });
    } catch (error) {
      this.instrumentation.emit({
        type: 'publish-failed',
        queue,
        count: messages.length,
        durationMs: performance.now() - started,
        error: serializeError(error),
      });
      throw error;
    }

    this.instrumentation.emit({
      type: 'published',
      queue,
      envelopeIds: envelopes.map((e) => e.id),
      durationMs: performance.now() - started,
    });
    this.logger.debug('Mensagem(ns) publicada(s)', { queue, count: messages.length });
  }

  private assertSize(queue: string, entries: Array<{ body: string; options?: TransportPublishOptions }>): void {
    const max = this.transport.maxMessageBytes;
    if (!max) return;
    for (const entry of entries) {
      const size = measureMessageBytes(entry.body, entry.options?.attributes);
      if (size > max) throw new MessageTooLargeError(queue, size, max);
    }
  }

  private async publishSequentially(
    queue: string,
    entries: Array<{ body: string; options?: TransportPublishOptions }>,
  ): Promise<void> {
    const failed: Array<{ index: number; error: SerializedError }> = [];
    for (const [index, entry] of entries.entries()) {
      try {
        await this.transport.publish(queue, entry.body, entry.options);
      } catch (error) {
        failed.push({ index, error: serializeError(error) });
      }
    }
    if (failed.length > 0) throw new BatchPublishError(queue, failed, entries.length);
  }

  // ---------------------------------------------------------------------------
  // Consumo
  // ---------------------------------------------------------------------------

  private async handleMessage<T>(
    definition: QueueDefinition<T>,
    handler: ConsumeHandler<T>,
    message: IncomingMessage,
  ): Promise<void> {
    const started = performance.now();
    let envelope: Envelope<unknown> | null = null;
    let parseError: unknown;
    try {
      envelope = parseEnvelope(message.body);
    } catch (error) {
      parseError = error;
    }

    await this.instrumentation.wrapProcess(
      { queue: definition.name, messageId: message.id, attempt: message.attempt, envelope },
      () =>
        envelope
          ? this.process(definition, handler, message, envelope, started)
          : this.sendToDeadLetter(definition, message, null, started, {
              reason: 'invalid-envelope',
              error: serializeError(parseError),
            }),
    );
  }

  private async process<T>(
    definition: QueueDefinition<T>,
    handler: ConsumeHandler<T>,
    message: IncomingMessage,
    envelope: Envelope<unknown>,
    started: number,
  ): Promise<ProcessResult> {
    const log = { queue: definition.name, messageId: message.id, envelopeId: envelope.id, attempt: message.attempt };

    // 1. Tipo
    if (envelope.type !== definition.name) {
      if (definition.strictType) {
        return this.sendToDeadLetter(definition, message, envelope, started, {
          reason: 'unexpected-type',
          error: { name: 'UnexpectedTypeError', message: `Esperado "${definition.name}", recebido "${envelope.type}"` },
        });
      }
      this.logger.warn('Tipo do envelope diferente do nome da fila', { ...log, envelopeType: envelope.type });
    }

    // 2. Versão
    if (envelope.version < definition.minVersion) {
      return this.sendToDeadLetter(definition, message, envelope, started, {
        reason: 'unsupported-version',
        error: {
          name: 'UnsupportedVersionError',
          message: `Versão ${envelope.version} abaixo da mínima aceita (${definition.minVersion})`,
        },
      });
    }
    if (envelope.version > definition.version) {
      // Provavelmente um deploy em andamento: o produtor já está na versão nova e este consumidor ainda não
      if (message.attempt >= definition.retry.maxAttempts) {
        return this.sendToDeadLetter(definition, message, envelope, started, {
          reason: 'unsupported-version',
          error: {
            name: 'UnsupportedVersionError',
            message: `Versão ${envelope.version} maior que a suportada por este consumidor (${definition.version})`,
          },
        });
      }
      const delayMs = computeRetryDelay(definition.retry, message.attempt);
      this.logger.warn('Mensagem de versão mais nova que a suportada, adiando', { ...log, version: envelope.version });
      this.instrumentation.emit({
        type: 'deferred',
        queue: definition.name,
        messageId: message.id,
        envelopeId: envelope.id,
        reason: 'newer-version',
        delayMs,
      });
      await message.retry(delayMs);
      return { outcome: 'deferred', reason: 'newer-version' };
    }

    // 3. Upcast + validação
    let payload: unknown;
    try {
      payload = upcastPayload(definition, envelope.version, envelope.payload);
    } catch (error) {
      return this.sendToDeadLetter(definition, message, envelope, started, {
        reason: 'validation',
        error: serializeError(error),
      });
    }
    const result = await this.validator.validate(definition.schema, payload);
    if (!result.ok) {
      return this.sendToDeadLetter(definition, message, envelope, started, {
        reason: 'validation',
        error: serializeError(new MessageValidationError(definition.name, result.issues)),
        issues: result.issues,
      });
    }

    // 4. Idempotência
    const idempotency = definition.idempotency;
    const store = this.idempotencyStore;
    let idempotencyKey: string | undefined;
    let acquired = false;
    if (idempotency && store) {
      idempotencyKey = `${definition.name}:${idempotency.key ? idempotency.key(envelope, result.value) : envelope.id}`;
      let status;
      try {
        status = await store.acquire(idempotencyKey, idempotency.lockTtlMs);
      } catch (error) {
        return this.handleFailure(definition, message, envelope, started, error);
      }

      if (status === 'completed') {
        this.logger.info('Mensagem já processada, ignorando duplicata', { ...log, idempotencyKey });
        await message.ack();
        this.instrumentation.emit({
          type: 'duplicate-skipped',
          queue: definition.name,
          messageId: message.id,
          envelopeId: envelope.id,
          idempotencyKey,
          durationMs: performance.now() - started,
        });
        return { outcome: 'duplicate' };
      }
      if (status === 'in-progress') {
        // Outra instância está processando. Não conta para a DLQ: a reserva expira sozinha se ela morrer.
        const delayMs = Math.min(idempotency.lockTtlMs, Math.max(computeRetryDelay(definition.retry, 1), 1_000));
        this.logger.info('Mensagem em processamento em outra instância, adiando', { ...log, idempotencyKey });
        this.instrumentation.emit({
          type: 'deferred',
          queue: definition.name,
          messageId: message.id,
          envelopeId: envelope.id,
          reason: 'in-progress',
          delayMs,
        });
        await message.retry(delayMs);
        return { outcome: 'deferred', reason: 'in-progress' };
      }
      acquired = true;
    }

    // 5. Handler
    try {
      await this.runHandler(definition, handler, result.value, {
        queue: definition.name,
        attempt: message.attempt,
        envelope,
        idempotencyKey,
      });
    } catch (error) {
      if (acquired && store && idempotencyKey) {
        await store.release(idempotencyKey).catch((releaseError: unknown) =>
          this.logger.error('Falha ao liberar chave de idempotência', {
            ...log,
            idempotencyKey,
            error: serializeError(releaseError).message,
          }),
        );
      }
      return this.handleFailure(definition, message, envelope, started, error);
    }

    // 6. Sucesso
    if (acquired && store && idempotencyKey && idempotency) {
      try {
        await store.complete(idempotencyKey, idempotency.ttlMs);
      } catch (error) {
        // O handler já rodou: confirma mesmo assim, mas registra que uma reentrega não seria detectada
        this.logger.error('Falha ao marcar mensagem como concluída no store de idempotência', {
          ...log,
          idempotencyKey,
          error: serializeError(error).message,
        });
      }
    }
    await message.ack();
    this.instrumentation.emit({
      type: 'processed',
      queue: definition.name,
      messageId: message.id,
      envelopeId: envelope.id,
      attempt: message.attempt,
      durationMs: performance.now() - started,
      ageMs: Math.max(0, Date.now() - Date.parse(envelope.occurredAt)),
    });
    return { outcome: 'processed' };
  }

  private async runHandler<T>(
    definition: QueueDefinition<T>,
    handler: ConsumeHandler<T>,
    payload: T,
    base: Omit<MessageContext, 'signal'>,
  ): Promise<void> {
    const controller = new AbortController();
    this.inFlight.add(controller);
    const context: MessageContext = { ...base, signal: controller.signal };
    let timer: NodeJS.Timeout | undefined;

    try {
      const run = Promise.resolve().then(() => runWithMessageContext(context, () => handler(payload, context)));
      if (definition.timeoutMs === null) {
        await run;
        return;
      }
      const timeoutMs = definition.timeoutMs;
      await Promise.race([
        run,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            const error = new HandlerTimeoutError(definition.name, timeoutMs);
            controller.abort(error);
            reject(error);
          }, timeoutMs);
        }),
      ]);
    } finally {
      clearTimeout(timer);
      this.inFlight.delete(controller);
    }
  }

  private async handleFailure<T>(
    definition: QueueDefinition<T>,
    message: IncomingMessage,
    envelope: Envelope<unknown>,
    started: number,
    error: unknown,
  ): Promise<ProcessResult> {
    if (error instanceof NonRetryableError) {
      return this.sendToDeadLetter(definition, message, envelope, started, {
        reason: 'non-retryable',
        error: serializeError(error),
      });
    }
    if (message.attempt >= definition.retry.maxAttempts) {
      return this.sendToDeadLetter(definition, message, envelope, started, {
        reason: 'max-attempts',
        error: serializeError(error),
      });
    }

    const delayMs = computeRetryDelay(definition.retry, message.attempt);
    const serialized = serializeError(error);
    this.logger.warn('Falha no handler, nova tentativa agendada', {
      queue: definition.name,
      messageId: message.id,
      envelopeId: envelope.id,
      attempt: message.attempt,
      delayMs,
      error: serialized.message,
    });
    await message.retry(delayMs);
    this.instrumentation.emit({
      type: 'retry-scheduled',
      queue: definition.name,
      messageId: message.id,
      envelopeId: envelope.id,
      attempt: message.attempt,
      delayMs,
      durationMs: performance.now() - started,
      error: serialized,
    });
    return { outcome: 'retry', error: serialized };
  }

  private async sendToDeadLetter<T>(
    definition: QueueDefinition<T>,
    message: IncomingMessage,
    envelope: Envelope<unknown> | null,
    started: number,
    info: DeadLetterInfo,
  ): Promise<ProcessResult> {
    const log = {
      queue: definition.name,
      messageId: message.id,
      envelopeId: envelope?.id,
      attempt: message.attempt,
      reason: info.reason,
      error: info.error.message,
    };

    if (definition.deadLetterQueue === null) {
      this.logger.error('Mensagem descartada (fila sem DLQ)', log);
      await message.ack();
    } else {
      this.logger.error('Mensagem enviada para a DLQ', { ...log, deadLetterQueue: definition.deadLetterQueue });
      await message.deadLetter(info);
    }

    this.instrumentation.emit({
      type: 'dead-lettered',
      queue: definition.name,
      messageId: message.id,
      envelopeId: envelope?.id,
      attempt: message.attempt,
      reason: info.reason,
      deadLetterQueue: definition.deadLetterQueue,
      durationMs: performance.now() - started,
      error: info.error,
    });
    return {
      outcome: definition.deadLetterQueue === null ? 'discarded' : 'dead-letter',
      reason: info.reason,
      error: info.error,
    };
  }

  private onTransportError(queue: string, error: unknown, phase: TransportErrorPhase): void {
    this.instrumentation.emit({ type: 'transport-error', queue, phase, error: serializeError(error) });
  }

  private assertOpen(): void {
    if (this.closed) throw new Error('QueueClient já foi fechado');
  }
}

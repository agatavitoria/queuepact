import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  GetQueueAttributesCommand,
  GetQueueUrlCommand,
  ReceiveMessageCommand,
  SendMessageBatchCommand,
  SendMessageCommand,
  SQSClient,
  type Message,
  type MessageAttributeValue,
  type SendMessageBatchRequestEntry,
  type SQSClientConfig,
} from '@aws-sdk/client-sqs';
import {
  BatchPublishError,
  buildDeadLetterBody,
  consoleLogger,
  measureMessageBytes,
  serializeError,
  type IncomingMessage,
  type Logger,
  type QueueTransport,
  type SerializedError,
  type Subscription,
  type TransportBatchEntry,
  type TransportErrorPhase,
  type TransportMessageHandler,
  type TransportPublishOptions,
  type TransportReceiveOptions,
  type TransportSubscribeOptions,
} from '../core';

/** Limites do SQS. */
const MAX_DELAY_SECONDS = 900; // 15 minutos
const MAX_VISIBILITY_TIMEOUT_SECONDS = 43_200; // 12 horas
const MAX_MESSAGES_PER_RECEIVE = 10;
const MAX_WAIT_TIME_SECONDS = 20;
const MAX_BATCH_ENTRIES = 10;
/** 1 MiB desde agosto de 2025 (antes era 256 KiB). Vale também para o total de um lote. */
const DEFAULT_MAX_MESSAGE_BYTES = 1_048_576;
const DEFAULT_VISIBILITY_TIMEOUT_SECONDS = 30;

export interface SqsTransportOptions {
  /** Cliente já configurado. Se omitido, um novo é criado com `clientConfig`. */
  client?: SQSClient;
  clientConfig?: SQSClientConfig;
  /**
   * Mapa nome lógico da fila → URL. Filas que não estiverem aqui
   * são resolvidas com GetQueueUrl usando o próprio nome (resultado fica em cache).
   */
  queueUrls?: Record<string, string>;
  /** Long polling, em segundos (0–20). Padrão: 20. */
  waitTimeSeconds?: number;
  /** Mensagens por ReceiveMessage (1–10). Padrão: 10. */
  maxMessagesPerReceive?: number;
  /**
   * Visibility timeout aplicado no receive e renovado pelo heartbeat.
   * Se omitido, é lido da configuração da fila (GetQueueAttributes).
   */
  visibilityTimeoutSeconds?: number;
  /**
   * Renova o visibility timeout enquanto o handler roda, para que mensagens demoradas
   * não sejam entregues de novo a outro consumidor. Padrão: true.
   */
  heartbeat?: boolean;
  /** Tamanho máximo de mensagem configurado nas filas. Padrão: 1 MiB (limite do SQS). */
  maxMessageBytes?: number;
  /** Pausa inicial depois de um erro no ReceiveMessage; dobra a cada erro seguido até 30s. Padrão: 1000ms. */
  receiveErrorBackoffMs?: number;
  logger?: Logger;
}

/**
 * Transport para Amazon SQS.
 * - ack → DeleteMessage
 * - retry(delay) → ChangeMessageVisibility (a mensagem volta depois do delay)
 * - deadLetter → SendMessage na DLQ + DeleteMessage
 * - tentativa atual → atributo ApproximateReceiveCount
 * - heartbeat → ChangeMessageVisibility periódico enquanto o handler roda
 */
export class SqsTransport implements QueueTransport {
  readonly maxMessageBytes: number;
  private readonly client: SQSClient;
  private readonly ownsClient: boolean;
  private readonly queueUrls: Record<string, string>;
  private readonly urlCache = new Map<string, Promise<string>>();
  private readonly pollers = new Set<SqsPoller>();
  private readonly logger: Logger;
  private readonly waitTimeSeconds: number;
  private readonly maxMessagesPerReceive: number;
  private readonly visibilityTimeoutSeconds?: number;
  private readonly heartbeat: boolean;
  private readonly receiveErrorBackoffMs: number;
  private closed = false;

  constructor(options: SqsTransportOptions = {}) {
    this.client = options.client ?? new SQSClient(options.clientConfig ?? {});
    this.ownsClient = !options.client;
    this.queueUrls = { ...options.queueUrls };
    this.logger = options.logger ?? consoleLogger;
    this.waitTimeSeconds = clamp(options.waitTimeSeconds ?? MAX_WAIT_TIME_SECONDS, 0, MAX_WAIT_TIME_SECONDS);
    this.maxMessagesPerReceive = clamp(
      options.maxMessagesPerReceive ?? MAX_MESSAGES_PER_RECEIVE,
      1,
      MAX_MESSAGES_PER_RECEIVE,
    );
    this.visibilityTimeoutSeconds = options.visibilityTimeoutSeconds;
    this.heartbeat = options.heartbeat ?? true;
    this.maxMessageBytes = options.maxMessageBytes ?? DEFAULT_MAX_MESSAGE_BYTES;
    this.receiveErrorBackoffMs = options.receiveErrorBackoffMs ?? 1_000;
  }

  async publish(queue: string, body: string, options: TransportPublishOptions = {}): Promise<void> {
    this.assertOpen();
    const queueUrl = await this.resolveQueueUrl(queue);
    await this.client.send(new SendMessageCommand({ QueueUrl: queueUrl, MessageBody: body, ...toSendParams(options) }));
  }

  /** SendMessageBatch em blocos de até 10 mensagens e 1 MiB. Lança BatchPublishError com os índices que falharam. */
  async publishBatch(queue: string, entries: TransportBatchEntry[]): Promise<void> {
    this.assertOpen();
    const queueUrl = await this.resolveQueueUrl(queue);
    const failed: Array<{ index: number; error: SerializedError }> = [];

    for (const chunk of chunkEntries(entries, this.maxMessageBytes)) {
      try {
        const response = await this.client.send(
          new SendMessageBatchCommand({
            QueueUrl: queueUrl,
            Entries: chunk.map(({ entry, index }): SendMessageBatchRequestEntry => ({
              Id: String(index),
              MessageBody: entry.body,
              ...toSendParams(entry.options ?? {}),
            })),
          }),
        );
        for (const failure of response.Failed ?? []) {
          failed.push({
            index: Number(failure.Id),
            error: { name: failure.Code ?? 'SendMessageBatchError', message: failure.Message ?? 'Falha no envio' },
          });
        }
      } catch (error) {
        for (const { index } of chunk) failed.push({ index, error: serializeError(error) });
      }
    }

    if (failed.length > 0) throw new BatchPublishError(queue, failed, entries.length);
  }

  async subscribe(
    queue: string,
    handler: TransportMessageHandler,
    options: TransportSubscribeOptions,
  ): Promise<Subscription> {
    this.assertOpen();
    // Resolve tudo já no subscribe para que erro de configuração apareça na inicialização
    const queueUrl = await this.resolveQueueUrl(queue);
    const deadLetterQueueUrl = options.deadLetterQueue ? await this.resolveQueueUrl(options.deadLetterQueue) : null;
    const visibilityTimeoutSeconds = this.visibilityTimeoutSeconds ?? (await this.readVisibilityTimeout(queueUrl));

    const poller = new SqsPoller({
      client: this.client,
      queue,
      queueUrl,
      deadLetterQueueUrl,
      handler,
      concurrency: options.concurrency,
      maxMessagesPerReceive: this.maxMessagesPerReceive,
      waitTimeSeconds: this.waitTimeSeconds,
      visibilityTimeoutSeconds,
      applyVisibilityOnReceive: this.visibilityTimeoutSeconds !== undefined,
      heartbeat: this.heartbeat,
      receiveErrorBackoffMs: this.receiveErrorBackoffMs,
      logger: this.logger,
      onError: options.onError,
    });
    this.pollers.add(poller);
    poller.start();

    return {
      close: async () => {
        this.pollers.delete(poller);
        await poller.close();
      },
    };
  }

  /** Um ReceiveMessage avulso (usado pelo redrive). */
  async receive(queue: string, options: TransportReceiveOptions): Promise<IncomingMessage[]> {
    this.assertOpen();
    const queueUrl = await this.resolveQueueUrl(queue);
    const response = await this.client.send(
      new ReceiveMessageCommand({
        QueueUrl: queueUrl,
        MaxNumberOfMessages: clamp(options.maxMessages, 1, MAX_MESSAGES_PER_RECEIVE),
        WaitTimeSeconds: clamp(Math.ceil((options.waitTimeMs ?? 0) / 1000), 0, MAX_WAIT_TIME_SECONDS),
        MessageSystemAttributeNames: ['ApproximateReceiveCount', 'MessageGroupId'],
        MessageAttributeNames: ['All'],
      }),
    );
    return (response.Messages ?? []).flatMap((message) => {
      const handle = message.ReceiptHandle;
      if (!handle) return [];
      return [
        createIncomingMessage(this.client, message, handle, {
          queue,
          queueUrl,
          deadLetterQueueUrl: null,
          logger: this.logger,
        }),
      ];
    });
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    const pollers = [...this.pollers];
    this.pollers.clear();
    await Promise.all(pollers.map((p) => p.close()));
    if (this.ownsClient) this.client.destroy();
  }

  /** Resolve a URL de uma fila (mapa de configuração ou GetQueueUrl, com cache). */
  resolveQueueUrl(queue: string): Promise<string> {
    const configured = this.queueUrls[queue];
    if (configured) return Promise.resolve(configured);

    let cached = this.urlCache.get(queue);
    if (!cached) {
      cached = this.client
        .send(new GetQueueUrlCommand({ QueueName: queue }))
        .then((res) => {
          if (!res.QueueUrl) throw new Error(`SQS não retornou URL para a fila "${queue}"`);
          return res.QueueUrl;
        })
        .catch((error: unknown) => {
          this.urlCache.delete(queue);
          throw new Error(`Não foi possível resolver a URL da fila SQS "${queue}": ${serializeError(error).message}`, {
            cause: error,
          });
        });
      this.urlCache.set(queue, cached);
    }
    return cached;
  }

  private async readVisibilityTimeout(queueUrl: string): Promise<number> {
    try {
      const response = await this.client.send(
        new GetQueueAttributesCommand({ QueueUrl: queueUrl, AttributeNames: ['VisibilityTimeout'] }),
      );
      const value = Number(response.Attributes?.VisibilityTimeout);
      return Number.isFinite(value) && value > 0 ? value : DEFAULT_VISIBILITY_TIMEOUT_SECONDS;
    } catch (error) {
      this.logger.warn('Não foi possível ler o VisibilityTimeout da fila; usando 30s', {
        queueUrl,
        error: serializeError(error).message,
      });
      return DEFAULT_VISIBILITY_TIMEOUT_SECONDS;
    }
  }

  private assertOpen(): void {
    if (this.closed) throw new Error('SqsTransport já foi fechado');
  }
}

interface SqsPollerOptions {
  client: SQSClient;
  queue: string;
  queueUrl: string;
  deadLetterQueueUrl: string | null;
  handler: TransportMessageHandler;
  concurrency: number;
  maxMessagesPerReceive: number;
  waitTimeSeconds: number;
  visibilityTimeoutSeconds: number;
  applyVisibilityOnReceive: boolean;
  heartbeat: boolean;
  receiveErrorBackoffMs: number;
  logger: Logger;
  onError?: (error: unknown, phase: TransportErrorPhase) => void;
}

/** Loop de long polling de uma fila, respeitando o limite de concorrência. */
class SqsPoller {
  private running = false;
  private readonly abort = new AbortController();
  private readonly inFlight = new Set<Promise<void>>();
  private loopDone: Promise<void> = Promise.resolve();

  constructor(private readonly options: SqsPollerOptions) {}

  start(): void {
    this.running = true;
    this.loopDone = this.loop();
  }

  async close(): Promise<void> {
    if (!this.running) {
      await this.loopDone;
      return;
    }
    this.running = false;
    this.abort.abort();
    await this.loopDone;
    await Promise.allSettled([...this.inFlight]);
  }

  private async loop(): Promise<void> {
    const { client, queueUrl, logger, queue } = this.options;
    let consecutiveErrors = 0;

    while (this.running) {
      // Espera abrir espaço antes de buscar mais mensagens
      while (this.running && this.inFlight.size >= this.options.concurrency) {
        await Promise.race(this.inFlight);
      }
      if (!this.running) break;

      const capacity = Math.min(this.options.maxMessagesPerReceive, this.options.concurrency - this.inFlight.size);

      let messages: Message[];
      try {
        const response = await client.send(
          new ReceiveMessageCommand({
            QueueUrl: queueUrl,
            MaxNumberOfMessages: capacity,
            WaitTimeSeconds: this.options.waitTimeSeconds,
            VisibilityTimeout: this.options.applyVisibilityOnReceive
              ? this.options.visibilityTimeoutSeconds
              : undefined,
            MessageSystemAttributeNames: ['ApproximateReceiveCount', 'MessageGroupId'],
            MessageAttributeNames: ['All'],
          }),
          { abortSignal: this.abort.signal },
        );
        messages = response.Messages ?? [];
        consecutiveErrors = 0;
      } catch (error) {
        if (!this.running) break;
        consecutiveErrors += 1;
        const backoff = Math.min(this.options.receiveErrorBackoffMs * 2 ** (consecutiveErrors - 1), 30_000);
        logger.error('Erro ao receber mensagens do SQS', {
          queue,
          consecutiveErrors,
          retryInMs: backoff,
          error: serializeError(error).message,
        });
        this.options.onError?.(error, 'receive');
        await sleep(backoff, this.abort.signal);
        continue;
      }

      for (const message of messages) {
        const task = this.process(message).finally(() => this.inFlight.delete(task));
        this.inFlight.add(task);
      }
    }
  }

  private async process(message: Message): Promise<void> {
    const { client, queue, queueUrl, handler, logger, visibilityTimeoutSeconds } = this.options;
    const receiptHandle = message.ReceiptHandle;
    if (!receiptHandle) return;

    // Heartbeat: renova a visibilidade na metade do timeout enquanto o handler roda
    let heartbeatTimer: NodeJS.Timeout | undefined;
    let pendingBeat: Promise<unknown> = Promise.resolve();
    let stopped = false;
    const stopHeartbeat = async () => {
      stopped = true;
      clearInterval(heartbeatTimer);
      await pendingBeat; // evita que uma renovação em voo sobrescreva o retry/ack
    };
    if (this.options.heartbeat) {
      const intervalMs = Math.max(1_000, (visibilityTimeoutSeconds * 1000) / 2);
      heartbeatTimer = setInterval(() => {
        if (stopped) return;
        pendingBeat = client
          .send(
            new ChangeMessageVisibilityCommand({
              QueueUrl: queueUrl,
              ReceiptHandle: receiptHandle,
              VisibilityTimeout: visibilityTimeoutSeconds,
            }),
          )
          .catch((error: unknown) => {
            logger.warn('Falha ao renovar a visibilidade da mensagem', {
              queue,
              messageId: message.MessageId,
              error: serializeError(error).message,
            });
            this.options.onError?.(error, 'heartbeat');
          });
      }, intervalMs);
    }

    const incoming = createIncomingMessage(client, message, receiptHandle, {
      queue,
      queueUrl,
      deadLetterQueueUrl: this.options.deadLetterQueueUrl,
      logger,
      beforeSettle: stopHeartbeat,
    });

    try {
      await handler(incoming);
    } catch (error) {
      // A mensagem não foi removida: volta para a fila quando o visibility timeout expirar
      logger.error('Erro ao finalizar mensagem do SQS', {
        queue,
        messageId: incoming.id,
        error: serializeError(error).message,
      });
      this.options.onError?.(error, 'settle');
    } finally {
      await stopHeartbeat();
    }
  }
}

interface IncomingContext {
  queue: string;
  queueUrl: string;
  deadLetterQueueUrl: string | null;
  logger: Logger;
  beforeSettle?: () => Promise<void>;
}

function createIncomingMessage(
  client: SQSClient,
  message: Message,
  receiptHandle: string,
  ctx: IncomingContext,
): IncomingMessage {
  const before = ctx.beforeSettle ?? (async () => undefined);
  const deleteMessage = () =>
    client.send(new DeleteMessageCommand({ QueueUrl: ctx.queueUrl, ReceiptHandle: receiptHandle }));

  const incoming: IncomingMessage = {
    id: message.MessageId ?? 'desconhecido',
    body: message.Body ?? '',
    attempt: Number(message.Attributes?.ApproximateReceiveCount ?? '1'),
    groupId: message.Attributes?.MessageGroupId,
    ack: async () => {
      await before();
      await deleteMessage();
    },
    retry: async (delayMs: number) => {
      await before();
      await client.send(
        new ChangeMessageVisibilityCommand({
          QueueUrl: ctx.queueUrl,
          ReceiptHandle: receiptHandle,
          VisibilityTimeout: clamp(Math.ceil(delayMs / 1000), 0, MAX_VISIBILITY_TIMEOUT_SECONDS),
        }),
      );
    },
    deadLetter: async (info) => {
      if (!ctx.deadLetterQueueUrl) throw new Error(`A fila "${ctx.queue}" não tem DLQ configurada`);
      await before();
      await client.send(
        new SendMessageCommand({
          QueueUrl: ctx.deadLetterQueueUrl,
          MessageBody: buildDeadLetterBody(ctx.queue, incoming, info),
          MessageAttributes: message.MessageAttributes,
          // DLQ FIFO exige group id; usa o mesmo da mensagem original quando houver
          MessageGroupId: incoming.groupId,
          MessageDeduplicationId: ctx.deadLetterQueueUrl.endsWith('.fifo') ? message.MessageId : undefined,
        }),
      );
      try {
        await deleteMessage();
      } catch (error) {
        // A cópia já está na DLQ, mas a original vai reaparecer: com idempotência, o reprocessamento vira no-op
        ctx.logger.error('Mensagem copiada para a DLQ, mas não removida da fila original (pode ser reprocessada)', {
          queue: ctx.queue,
          messageId: incoming.id,
          error: serializeError(error).message,
        });
        throw error;
      }
    },
  };
  return incoming;
}

function toSendParams(options: TransportPublishOptions) {
  return {
    DelaySeconds: options.delayMs ? clamp(Math.ceil(options.delayMs / 1000), 0, MAX_DELAY_SECONDS) : undefined,
    MessageGroupId: options.groupId,
    MessageDeduplicationId: options.deduplicationId,
    MessageAttributes: toMessageAttributes(options.attributes),
  };
}

/** Divide o lote respeitando o máximo de 10 mensagens e o tamanho total por requisição. */
function chunkEntries(
  entries: TransportBatchEntry[],
  maxBytes: number,
): Array<Array<{ entry: TransportBatchEntry; index: number }>> {
  const chunks: Array<Array<{ entry: TransportBatchEntry; index: number }>> = [];
  let current: Array<{ entry: TransportBatchEntry; index: number }> = [];
  let currentBytes = 0;

  entries.forEach((entry, index) => {
    const size = measureMessageBytes(entry.body, entry.options?.attributes);
    if (current.length > 0 && (current.length >= MAX_BATCH_ENTRIES || currentBytes + size > maxBytes)) {
      chunks.push(current);
      current = [];
      currentBytes = 0;
    }
    current.push({ entry, index });
    currentBytes += size;
  });
  if (current.length > 0) chunks.push(current);
  return chunks;
}

function toMessageAttributes(attributes?: Record<string, string>): Record<string, MessageAttributeValue> | undefined {
  if (!attributes) return undefined;
  const entries = Object.entries(attributes);
  if (entries.length === 0) return undefined;
  return Object.fromEntries(entries.map(([key, value]) => [key, { DataType: 'String', StringValue: value }]));
}

function clamp(value: number, min: number, max: number): number {
  return Math.min(Math.max(value, min), max);
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
    signal?.addEventListener(
      'abort',
      () => {
        clearTimeout(timer);
        resolve();
      },
      { once: true },
    );
  });
}

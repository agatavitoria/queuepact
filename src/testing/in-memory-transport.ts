import { randomUUID } from 'node:crypto';
import {
  buildDeadLetterBody,
  noopLogger,
  serializeError,
  type IncomingMessage,
  type Logger,
  type QueueTransport,
  type Subscription,
  type TransportBatchEntry,
  type TransportMessageHandler,
  type TransportPublishOptions,
  type TransportReceiveOptions,
  type TransportSubscribeOptions,
} from '../core';

export interface InMemoryTransportOptions {
  logger?: Logger;
  /**
   * Atraso para reentregar uma mensagem que o handler não finalizou
   * (simula o visibility timeout do broker). Padrão: 0.
   */
  redeliveryDelayMs?: number;
  /** Tamanho máximo da mensagem, para simular o limite do broker. Padrão: sem limite. */
  maxMessageBytes?: number;
  /** Visibility timeout das mensagens obtidas via receive(). Padrão: 30s. */
  receiveVisibilityMs?: number;
}

export interface StoredMessage {
  id: string;
  body: string;
  /** Quantas vezes já foi entregue. */
  deliveries: number;
  attributes?: Record<string, string>;
  groupId?: string;
}

interface ConsumerState {
  handler: TransportMessageHandler;
  concurrency: number;
  deadLetterQueue: string | null;
  onError?: TransportSubscribeOptions['onError'];
  inFlight: number;
  active: boolean;
}

/**
 * Transport em memória com a mesma semântica de entrega dos brokers reais
 * (tentativas, atraso, DLQ, concorrência). Ideal para testes dos serviços.
 */
export class InMemoryTransport implements QueueTransport {
  readonly maxMessageBytes?: number;
  private readonly queues = new Map<string, StoredMessage[]>();
  private readonly consumers = new Map<string, ConsumerState>();
  private readonly timers = new Set<NodeJS.Timeout>();
  private readonly visibilityTimers = new Set<NodeJS.Timeout>();
  private readonly logger: Logger;
  private readonly redeliveryDelayMs: number;
  private readonly receiveVisibilityMs: number;
  private closed = false;

  constructor(options: InMemoryTransportOptions = {}) {
    this.logger = options.logger ?? noopLogger;
    this.redeliveryDelayMs = options.redeliveryDelayMs ?? 0;
    this.maxMessageBytes = options.maxMessageBytes;
    this.receiveVisibilityMs = options.receiveVisibilityMs ?? 30_000;
  }

  async publish(queue: string, body: string, options: TransportPublishOptions = {}): Promise<void> {
    this.assertOpen();
    const message: StoredMessage = {
      id: randomUUID(),
      body,
      deliveries: 0,
      attributes: options.attributes,
      groupId: options.groupId,
    };
    this.enqueue(queue, message, options.delayMs ?? 0);
  }

  async publishBatch(queue: string, entries: TransportBatchEntry[]): Promise<void> {
    for (const entry of entries) await this.publish(queue, entry.body, entry.options);
  }

  async subscribe(
    queue: string,
    handler: TransportMessageHandler,
    options: TransportSubscribeOptions,
  ): Promise<Subscription> {
    this.assertOpen();
    if (this.consumers.has(queue)) {
      throw new Error(`Já existe um consumidor para a fila "${queue}" neste transport`);
    }

    const state: ConsumerState = {
      handler,
      concurrency: options.concurrency,
      deadLetterQueue: options.deadLetterQueue,
      onError: options.onError,
      inFlight: 0,
      active: true,
    };
    this.consumers.set(queue, state);
    this.dispatch(queue);

    return {
      close: async () => {
        state.active = false;
        if (this.consumers.get(queue) === state) this.consumers.delete(queue);
        await waitUntil(() => state.inFlight === 0);
      },
    };
  }

  async receive(queue: string, options: TransportReceiveOptions): Promise<IncomingMessage[]> {
    this.assertOpen();
    const deadline = Date.now() + (options.waitTimeMs ?? 0);
    let list = this.queues.get(queue) ?? [];
    while (list.length === 0 && Date.now() < deadline) {
      await sleep(5);
      list = this.queues.get(queue) ?? [];
    }

    const taken = list.splice(0, options.maxMessages);
    return taken.map((message) => {
      message.deliveries += 1;
      let settled = false;
      // Sem confirmação, volta para a fila depois do "visibility timeout"
      const timer = setTimeout(() => {
        this.visibilityTimers.delete(timer);
        if (!settled) {
          settled = true;
          this.push(queue, message);
        }
      }, this.receiveVisibilityMs);
      timer.unref();
      this.visibilityTimers.add(timer);

      const settle = () => {
        if (settled) throw new Error(`Mensagem ${message.id} já foi finalizada`);
        settled = true;
        clearTimeout(timer);
        this.visibilityTimers.delete(timer);
      };
      return {
        id: message.id,
        body: message.body,
        attempt: message.deliveries,
        groupId: message.groupId,
        ack: async () => settle(),
        retry: async (delayMs: number) => {
          settle();
          this.enqueue(queue, message, Math.max(0, delayMs));
        },
        deadLetter: async () => {
          throw new Error('Mensagens obtidas via receive() não podem ir para a DLQ');
        },
      } satisfies IncomingMessage;
    });
  }

  async close(): Promise<void> {
    this.closed = true;
    for (const timer of [...this.timers, ...this.visibilityTimers]) clearTimeout(timer);
    this.timers.clear();
    this.visibilityTimers.clear();
    const states = [...this.consumers.values()];
    this.consumers.clear();
    for (const state of states) state.active = false;
    await waitUntil(() => states.every((s) => s.inFlight === 0));
  }

  // ---- Helpers para testes -------------------------------------------------

  /** Mensagens aguardando na fila (sem consumidor ou ainda não entregues). */
  peek(queue: string): StoredMessage[] {
    return [...(this.queues.get(queue) ?? [])];
  }

  /** Corpos das mensagens aguardando na fila, já convertidos de JSON. */
  peekJson<T = unknown>(queue: string): T[] {
    return this.peek(queue).map((m) => JSON.parse(m.body) as T);
  }

  /** Remove todas as mensagens de todas as filas. */
  purge(): void {
    this.queues.clear();
  }

  /**
   * Espera até não haver mensagens em processamento, reentregas agendadas
   * nem mensagens pendentes em filas que têm consumidor.
   */
  async idle(timeoutMs = 5_000): Promise<void> {
    await waitUntil(() => this.isIdle(), timeoutMs);
  }

  // ---- Internos ------------------------------------------------------------

  private assertOpen(): void {
    if (this.closed) throw new Error('InMemoryTransport já foi fechado');
  }

  private isIdle(): boolean {
    if (this.timers.size > 0) return false;
    for (const [queue, state] of this.consumers) {
      if (state.inFlight > 0) return false;
      if (state.active && (this.queues.get(queue)?.length ?? 0) > 0) return false;
    }
    return true;
  }

  private enqueue(queue: string, message: StoredMessage, delayMs: number): void {
    if (delayMs > 0) {
      const timer = setTimeout(() => {
        this.timers.delete(timer);
        this.push(queue, message);
      }, delayMs);
      this.timers.add(timer);
      return;
    }
    this.push(queue, message);
  }

  private push(queue: string, message: StoredMessage): void {
    if (this.closed) return;
    let list = this.queues.get(queue);
    if (!list) {
      list = [];
      this.queues.set(queue, list);
    }
    list.push(message);
    this.dispatch(queue);
  }

  private dispatch(queue: string): void {
    const state = this.consumers.get(queue);
    const list = this.queues.get(queue);
    if (!state || !state.active || !list) return;

    while (state.inFlight < state.concurrency && list.length > 0) {
      const message = list.shift()!;
      message.deliveries += 1;
      state.inFlight += 1;
      void this.deliver(queue, state, message).finally(() => {
        state.inFlight -= 1;
        this.dispatch(queue);
      });
    }
  }

  private async deliver(queue: string, state: ConsumerState, message: StoredMessage): Promise<void> {
    let settled = false;
    const settle = () => {
      if (settled) throw new Error(`Mensagem ${message.id} já foi finalizada`);
      settled = true;
    };

    const incoming: IncomingMessage = {
      id: message.id,
      body: message.body,
      attempt: message.deliveries,
      groupId: message.groupId,
      ack: async () => {
        settle();
      },
      retry: async (delayMs: number) => {
        settle();
        this.enqueue(queue, message, Math.max(0, delayMs));
      },
      deadLetter: async (info) => {
        if (!state.deadLetterQueue) {
          throw new Error(`A fila "${queue}" não tem DLQ configurada`);
        }
        settle();
        await this.publish(state.deadLetterQueue, buildDeadLetterBody(queue, incoming, info), {
          attributes: message.attributes,
          groupId: message.groupId,
        });
      },
    };

    try {
      await state.handler(incoming);
    } catch (error) {
      this.logger.error('Erro não tratado ao processar mensagem', {
        queue,
        messageId: message.id,
        error: serializeError(error).message,
      });
      state.onError?.(error, 'settle');
    }

    if (!settled) {
      // Como no broker real: sem confirmação, a mensagem volta depois do "visibility timeout"
      settled = true;
      this.enqueue(queue, message, this.redeliveryDelayMs);
    }
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitUntil(condition: () => boolean, timeoutMs = 30_000): Promise<void> {
  const started = Date.now();
  while (!condition()) {
    if (Date.now() - started > timeoutMs) {
      throw new Error(`Tempo esgotado (${timeoutMs}ms) esperando a fila ficar ociosa`);
    }
    await sleep(5);
  }
}

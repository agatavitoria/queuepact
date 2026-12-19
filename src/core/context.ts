import { AsyncLocalStorage } from 'node:async_hooks';
import type { Envelope } from './envelope';

export interface MessageContext {
  queue: string;
  /** Número da tentativa atual, começando em 1. */
  attempt: number;
  /** Envelope completo (id, correlationId, headers...). O payload validado é o primeiro argumento do handler. */
  envelope: Envelope<unknown>;
  /** Abortado quando o handler estoura o timeoutMs ou o QueueClient é fechado à força. */
  signal: AbortSignal;
  /**
   * Chave de idempotência desta mensagem (quando a fila usa idempotência).
   * Use para gravar o processamento na mesma transação do banco (padrão inbox).
   */
  idempotencyKey?: string;
}

const storage = new AsyncLocalStorage<MessageContext>();

/**
 * Contexto da mensagem que está sendo processada no fluxo assíncrono atual, se houver.
 * Funciona em qualquer função chamada a partir do handler, sem precisar repassar parâmetros.
 */
export function getCurrentMessageContext(): MessageContext | undefined {
  return storage.getStore();
}

/** Uso interno: roda o handler dentro do contexto da mensagem. */
export function runWithMessageContext<R>(context: MessageContext, fn: () => R): R {
  return storage.run(context, fn);
}

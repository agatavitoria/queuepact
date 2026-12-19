import type { ValidationIssue } from './validator';

/**
 * Lance dentro de um handler quando não adianta tentar de novo
 * (ex.: registro referenciado não existe). A mensagem vai direto para a DLQ.
 */
export class NonRetryableError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = 'NonRetryableError';
  }
}

/** A mensagem recebida não é um envelope válido (JSON quebrado ou campos faltando). */
export class InvalidEnvelopeError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = 'InvalidEnvelopeError';
  }
}

/** O payload não passou na validação do DTO. */
export class MessageValidationError extends Error {
  constructor(
    readonly queue: string,
    readonly issues: ValidationIssue[],
  ) {
    super(
      `Payload inválido para a fila "${queue}": ` +
        issues.map((i) => (i.path ? `${i.path}: ${i.message}` : i.message)).join('; '),
    );
    this.name = 'MessageValidationError';
  }
}

/** A mensagem passa do tamanho máximo aceito pelo broker. */
export class MessageTooLargeError extends Error {
  constructor(
    readonly queue: string,
    readonly sizeBytes: number,
    readonly maxBytes: number,
  ) {
    super(`Mensagem para a fila "${queue}" tem ${sizeBytes} bytes; o máximo do broker é ${maxBytes}`);
    this.name = 'MessageTooLargeError';
  }
}

/** O handler passou do tempo limite configurado (timeoutMs). Conta como falha e entra no retry. */
export class HandlerTimeoutError extends Error {
  constructor(
    readonly queue: string,
    readonly timeoutMs: number,
  ) {
    super(`Handler da fila "${queue}" passou de ${timeoutMs}ms`);
    this.name = 'HandlerTimeoutError';
  }
}

/** Uma ou mais mensagens de um lote não foram publicadas. */
export class BatchPublishError extends Error {
  constructor(
    readonly queue: string,
    readonly failed: Array<{ index: number; error: SerializedError }>,
    readonly total: number,
  ) {
    super(
      `${failed.length} de ${total} mensagem(ns) não publicada(s) na fila "${queue}": ` +
        failed.map((f) => `[${f.index}] ${f.error.message}`).join('; '),
    );
    this.name = 'BatchPublishError';
  }
}

export interface SerializedError {
  name: string;
  message: string;
  stack?: string;
}

export function serializeError(error: unknown): SerializedError {
  if (error instanceof Error) {
    return { name: error.name, message: error.message, stack: error.stack };
  }
  return { name: 'UnknownError', message: String(error) };
}

import { randomUUID } from 'node:crypto';
import { serializeError } from './errors';
import { noopLogger, type Logger } from './logger';
import type {
  DeadLetterRecord,
  DeadLetterReason,
  IncomingMessage,
  QueueTransport,
  TransportReceiveOptions,
} from './transport';

export interface RedriveOptions {
  transport: QueueTransport;
  /** Fila de dead letter a ser lida. */
  deadLetterQueue: string;
  /** Decide quais mensagens voltam. Padrão: todas. */
  filter?: (record: DeadLetterRecord) => boolean;
  /** Atalho para filtrar por motivo. Combinado com `filter` (as duas condições precisam passar). */
  reasons?: DeadLetterReason[];
  /** Fila de destino. Padrão: a fila de origem gravada no registro. */
  targetQueue?: string;
  /** Máximo de mensagens movidas. Padrão: sem limite. */
  limit?: number;
  /** Só conta o que seria movido, sem mover nada. */
  dryRun?: boolean;
  logger?: Logger;
}

export interface RedriveResult {
  /** Movidas para a fila de destino (ou que seriam, em dry-run). */
  moved: number;
  /** Não passaram no filtro e ficaram na DLQ. */
  skipped: number;
  /** Corpo não é um registro de DLQ do pacote; ficaram na DLQ. */
  unreadable: number;
}

/**
 * Move mensagens da DLQ de volta para a fila de origem (ou outra), com filtro.
 * O corpo original é republicado sem mudanças, então o envelope mantém o mesmo id
 * (a idempotência continua valendo) e a contagem de tentativas recomeça.
 */
export async function redriveDeadLetters(options: RedriveOptions): Promise<RedriveResult> {
  const { transport, deadLetterQueue } = options;
  if (!transport.receive) {
    throw new Error('O transport configurado não suporta receive(), necessário para o redrive');
  }
  const receive: (queue: string, options: TransportReceiveOptions) => Promise<IncomingMessage[]> =
    transport.receive.bind(transport);
  const logger = options.logger ?? noopLogger;
  const limit = options.limit ?? Number.POSITIVE_INFINITY;
  const result: RedriveResult = { moved: 0, skipped: 0, unreadable: 0 };

  // Mensagens não movidas (filtradas, ilegíveis ou dry-run) ficam invisíveis enquanto a execução
  // percorre a DLQ e são liberadas no final, para não serem lidas duas vezes.
  const kept: IncomingMessage[] = [];
  const hold = (message: IncomingMessage) => {
    kept.push(message);
  };

  // Se uma mensagem já vista reaparecer (visibility timeout expirou), a DLQ foi percorrida inteira
  const seen = new Set<string>();
  let exhausted = false;

  try {
    await walk();
  } finally {
    await Promise.all(
      kept.map((message) =>
        message.retry(0).catch((error: unknown) =>
          logger.warn('Falha ao liberar mensagem na DLQ depois do redrive', {
            messageId: message.id,
            error: serializeError(error).message,
          }),
        ),
      ),
    );
  }
  return result;

  async function walk(): Promise<void> {
    while (result.moved < limit && !exhausted) {
      const messages = await receive(deadLetterQueue, {
        maxMessages: Math.min(10, limit - result.moved),
        waitTimeMs: 1_000,
      });
      if (messages.length === 0) break;

      for (const message of messages) {
        if (seen.has(message.id)) {
          exhausted = true;
          hold(message);
          continue;
        }
        seen.add(message.id);

        const record = parseRecord(message.body);
        if (!record) {
          result.unreadable += 1;
          hold(message);
          continue;
        }

        const selected =
          (!options.reasons || options.reasons.includes(record.reason)) && (!options.filter || options.filter(record));
        if (!selected || result.moved >= limit) {
          result.skipped += 1;
          hold(message);
          continue;
        }

        if (options.dryRun) {
          result.moved += 1;
          hold(message);
          continue;
        }

        const target = options.targetQueue ?? record.sourceQueue;
        const body = typeof record.original === 'string' ? record.original : JSON.stringify(record.original);
        await transport.publish(target, body, {
          groupId: record.groupId,
          // Em filas FIFO, um id novo evita que a janela de deduplicação descarte o reenvio
          deduplicationId: record.groupId ? randomUUID() : undefined,
        });
        await message.ack();
        result.moved += 1;
        logger.info('Mensagem reenviada da DLQ', { from: deadLetterQueue, to: target, reason: record.reason });
      }
    }
  }
}

function parseRecord(body: string): DeadLetterRecord | null {
  try {
    const record = JSON.parse(body) as Partial<DeadLetterRecord>;
    if (typeof record.sourceQueue === 'string' && typeof record.reason === 'string' && 'original' in record) {
      return record as DeadLetterRecord;
    }
  } catch {
    // não é JSON
  }
  return null;
}

/**
 * Conexão com o SQS local (ElasticMQ do docker-compose) e criação das filas do exemplo.
 */
import { CreateQueueCommand, SQSClient } from '@aws-sdk/client-sqs';
import type { Logger } from 'queuepact';

export const ENDPOINT = process.env.SQS_ENDPOINT ?? 'http://localhost:9324';

export function criarClienteSqs(): SQSClient {
  return new SQSClient({
    endpoint: ENDPOINT,
    region: 'us-east-1',
    // O ElasticMQ aceita qualquer credencial
    credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
  });
}

/** Cria as filas se ainda não existirem (CreateQueue é idempotente). */
export async function garantirFilas(sqs: SQSClient, nomes: string[]): Promise<void> {
  try {
    for (const nome of nomes) {
      await sqs.send(new CreateQueueCommand({ QueueName: nome }));
    }
  } catch (error) {
    console.error(`\nNão consegui falar com o SQS em ${ENDPOINT}. O container está rodando? (docker compose up -d)\n`);
    throw error;
  }
}

/** Logger mais enxuto para o terminal, sem os logs de debug. */
export const loggerExemplo: Logger = {
  debug: () => undefined,
  info: (msg, ctx) => console.log(`ℹ️  ${msg}`, ctx ?? ''),
  warn: (msg, ctx) => console.log(`⚠️  ${msg}`, ctx ?? ''),
  error: (msg, ctx) => console.log(`❌ ${msg}`, ctx ?? ''),
};

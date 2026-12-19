/**
 * Consumidor de exemplo. Rode em um terminal e deixe aberto:
 *   npm run exemplo:consumidor
 *
 * Pedidos com pedidoId começando em "erro-" simulam uma falha no processamento,
 * para você ver o retry e a ida para a DLQ. Ao sair (Ctrl+C), imprime as métricas.
 */
import { ClassValidatorMessageValidator, InMemoryIdempotencyStore, NonRetryableError, QueueClient } from 'queuepact';
import { SqsTransport } from 'queuepact/sqs';
import { PedidoCriado } from './contrato';
import { imprimirResumo, metricasEmMemoria } from './metricas';
import { criarClienteSqs, ENDPOINT, garantirFilas, loggerExemplo } from './sqs-local';

async function main() {
  const sqs = criarClienteSqs();
  await garantirFilas(sqs, ['pedido-criado', 'pedido-criado-dlq']);

  const queue = new QueueClient({
    transport: new SqsTransport({ client: sqs, logger: loggerExemplo }),
    validator: new ClassValidatorMessageValidator(),
    logger: loggerExemplo,
    // Em memória serve para uma instância; com várias, use RedisIdempotencyStore ou PostgresIdempotencyStore
    idempotencyStore: new InMemoryIdempotencyStore(),
    instrumentation: [metricasEmMemoria],
  });

  await queue.consume(
    PedidoCriado,
    async (pedido, ctx) => {
      const total = pedido.itens.reduce((soma, item) => soma + item.quantidade, 0);
      console.log(
        `📦 Pedido ${pedido.pedidoId} (tentativa ${ctx.attempt}) — ${total} item(ns), ` +
          `cliente ${pedido.emailCliente}, criado em ${pedido.criadoEm.toLocaleString('pt-BR')}` +
          (ctx.envelope.correlationId ? `, correlationId ${ctx.envelope.correlationId}` : ''),
      );

      // `criadoEm` chega como Date de verdade, não string: o DTO foi convertido e validado
      if (!(pedido.criadoEm instanceof Date)) throw new Error('criadoEm deveria ser Date');

      if (pedido.pedidoId.startsWith('erro-')) {
        throw new Error('Falha simulada no processamento');
      }
      if (pedido.pedidoId.startsWith('fatal-')) {
        throw new NonRetryableError('Falha que não adianta tentar de novo');
      }
      console.log(`✅ Pedido ${pedido.pedidoId} processado`);
    },
    { concurrency: 5 },
  );

  console.log(`\n👂 Escutando "pedido-criado" em ${ENDPOINT}. Ctrl+C para sair.\n`);

  const encerrar = async () => {
    console.log('\nEncerrando (esperando mensagens em andamento)...');
    await queue.close();
    imprimirResumo();
    process.exit(0);
  };
  process.on('SIGINT', encerrar);
  process.on('SIGTERM', encerrar);
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});

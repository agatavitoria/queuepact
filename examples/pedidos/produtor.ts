/**
 * Produtor de exemplo. Rode em outro terminal:
 *   npm run exemplo:produtor
 *
 * Publica:
 *  1. dois pedidos válidos               → processados
 *  2. um pedido "erro-..."               → 3 tentativas, depois DLQ
 *  3. um pedido "fatal-..."              → direto para a DLQ (NonRetryableError)
 *  4. um pedido inválido pelo pacote     → bloqueado no produtor, nem chega na fila
 *  5. um JSON fora do contrato, publicado sem passar pela validação
 *                                        → o consumidor manda direto para a DLQ
 *  6. um lote com 3 pedidos (publishBatch)
 *  7. o mesmo envelope do item 1 de novo → o consumidor ignora (idempotência)
 */
import { ClassValidatorMessageValidator, MessageValidationError, QueueClient } from 'queuepact';
import { SqsTransport } from 'queuepact/sqs';
import { randomUUID } from 'node:crypto';
import { PedidoCriado, type PedidoCriadoDto } from './contrato';
import { criarClienteSqs, garantirFilas, loggerExemplo } from './sqs-local';

function pedido(pedidoId: string): PedidoCriadoDto {
  return {
    pedidoId,
    emailCliente: 'agata@exemplo.com',
    criadoEm: new Date(),
    itens: [
      { produto: 'Ração', quantidade: 2 },
      { produto: 'Coleira', quantidade: 1 },
    ],
  };
}

async function main() {
  const sqs = criarClienteSqs();
  await garantirFilas(sqs, ['pedido-criado', 'pedido-criado-dlq']);

  const transport = new SqsTransport({ client: sqs, logger: loggerExemplo });
  const queue = new QueueClient({
    transport,
    validator: new ClassValidatorMessageValidator(),
    logger: loggerExemplo,
  });

  const correlationId = randomUUID();
  const sufixo = Date.now().toString().slice(-4);

  console.log('\n1) Pedidos válidos');
  const enviados = [];
  for (const id of [`ok-${sufixo}-a`, `ok-${sufixo}-b`]) {
    const envelope = await queue.publish(PedidoCriado, pedido(id), { correlationId });
    enviados.push(envelope);
    console.log(`   📤 ${id} publicado (envelope ${envelope.id})`);
  }

  console.log('\n2) Pedido que falha no consumidor (vai ter retry)');
  await queue.publish(PedidoCriado, pedido(`erro-${sufixo}`), { correlationId });
  console.log(`   📤 erro-${sufixo} publicado`);

  console.log('\n3) Pedido com falha que não adianta repetir');
  await queue.publish(PedidoCriado, pedido(`fatal-${sufixo}`), { correlationId });
  console.log(`   📤 fatal-${sufixo} publicado`);

  console.log('\n4) Pedido inválido (validação no produtor)');
  try {
    await queue.publish(PedidoCriado, {
      ...pedido(`invalido-${sufixo}`),
      emailCliente: 'isso-não-é-email',
      itens: [{ produto: 'Ração', quantidade: 0 }],
    });
  } catch (error) {
    if (!(error instanceof MessageValidationError)) throw error;
    console.log('   🛑 Bloqueado antes de publicar:');
    for (const issue of error.issues) console.log(`      - ${issue.path}: ${issue.message}`);
  }

  console.log('\n5) Mensagem fora do contrato publicada direto no transport (simula outro sistema)');
  await transport.publish(
    'pedido-criado',
    JSON.stringify({
      id: randomUUID(),
      type: 'pedido-criado',
      version: 1,
      occurredAt: new Date().toISOString(),
      payload: { pedidoId: 123, itens: [] },
    }),
  );
  console.log('   📤 publicada sem validação');

  console.log('\n6) Lote (publishBatch)');
  const lote = await queue.publishBatch(
    PedidoCriado,
    ['x', 'y', 'z'].map((l) => pedido(`lote-${sufixo}-${l}`)),
    { correlationId },
  );
  console.log(`   📤 ${lote.length} pedidos publicados numa chamada`);

  console.log('\n7) Reenvio do mesmo envelope (simula duplicata)');
  await queue.publishEnvelope('pedido-criado', enviados[0]);
  console.log(`   📤 envelope ${enviados[0].id} publicado de novo`);

  console.log(
    '\nPronto. Veja o terminal do consumidor e depois rode: npm run exemplo:dlq ou npm run exemplo:redrive\n',
  );
  await queue.close();
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});

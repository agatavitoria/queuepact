/**
 * Mostra (e remove) o que está na DLQ:
 *   npm run exemplo:dlq
 */
import { ReceiveMessageCommand, DeleteMessageCommand, GetQueueUrlCommand } from '@aws-sdk/client-sqs';
import type { DeadLetterRecord } from 'queuepact';
import { criarClienteSqs, garantirFilas } from './sqs-local';

async function main() {
  const sqs = criarClienteSqs();
  await garantirFilas(sqs, ['pedido-criado-dlq']);
  const { QueueUrl } = await sqs.send(new GetQueueUrlCommand({ QueueName: 'pedido-criado-dlq' }));

  let total = 0;
  while (true) {
    const { Messages = [] } = await sqs.send(
      new ReceiveMessageCommand({ QueueUrl, MaxNumberOfMessages: 10, WaitTimeSeconds: 1 }),
    );
    if (Messages.length === 0) break;

    for (const message of Messages) {
      total += 1;
      const record = JSON.parse(message.Body ?? '{}') as DeadLetterRecord;
      const original = record.original as { payload?: { pedidoId?: unknown } } | string;
      const pedidoId = typeof original === 'object' ? original.payload?.pedidoId : '(corpo não era JSON)';

      console.log(`\n💀 ${record.reason} — pedido ${String(pedidoId)}`);
      console.log(`   tentativa: ${record.attempt}  |  falhou em: ${record.failedAt}`);
      console.log(`   erro: ${record.error.message}`);
      for (const issue of record.issues ?? []) console.log(`   - ${issue.path}: ${issue.message}`);

      await sqs.send(new DeleteMessageCommand({ QueueUrl, ReceiptHandle: message.ReceiptHandle }));
    }
  }

  console.log(total === 0 ? '\nA DLQ está vazia.\n' : `\n${total} mensagem(ns) lida(s) e removida(s) da DLQ.\n`);
  sqs.destroy();
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});

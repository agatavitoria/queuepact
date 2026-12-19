/**
 * Devolve mensagens da DLQ para a fila de origem:
 *   npm run exemplo:redrive                    → todas
 *   npm run exemplo:redrive -- max-attempts    → só as que esgotaram as tentativas
 *   npm run exemplo:redrive -- --dry-run       → só mostra quantas seriam movidas
 */
import { redriveDeadLetters, type DeadLetterReason } from 'queuepact';
import { SqsTransport } from 'queuepact/sqs';
import { criarClienteSqs, garantirFilas, loggerExemplo } from './sqs-local';

async function main() {
  const args = process.argv.slice(2);
  const dryRun = args.includes('--dry-run');
  const reasons = args.filter((a) => !a.startsWith('--')) as DeadLetterReason[];

  const sqs = criarClienteSqs();
  await garantirFilas(sqs, ['pedido-criado', 'pedido-criado-dlq']);
  const transport = new SqsTransport({ client: sqs, logger: loggerExemplo });

  const result = await redriveDeadLetters({
    transport,
    deadLetterQueue: 'pedido-criado-dlq',
    reasons: reasons.length > 0 ? reasons : undefined,
    dryRun,
    logger: loggerExemplo,
  });

  console.log(
    `\n${dryRun ? '🔎 (dry-run) Seriam movidas' : '♻️  Movidas'}: ${result.moved}` +
      ` | ficaram na DLQ: ${result.skipped}` +
      (result.unreadable ? ` | ilegíveis: ${result.unreadable}` : '') +
      '\n',
  );
  await transport.close();
  sqs.destroy();
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});

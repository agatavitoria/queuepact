# queuepact

Pacote para centralizar a publicação e o consumo de filas em Node.js, com:

- **Contrato único por fila**: nome, DTO, versão, retry, DLQ e idempotência definidos uma vez e importados por produtor e consumidor.
- **Validação de DTO** (class-validator por padrão, plugável) na publicação, onde o erro aparece no produtor, e no consumo, onde a mensagem inválida vai para a DLQ.
- **Envelope padrão** em toda mensagem: `id`, `type`, `version`, `occurredAt`, `correlationId`, `causationId`, `headers`.
- **Retry com backoff, dead letter, timeouts e redrive** padronizados, independentes do broker.
- **Idempotência e outbox** para lidar com entregas duplicadas e publicações perdidas.
- **Observabilidade sem dependências**: eventos tipados, `diagnostics_channel` do Node e adaptadores opcionais (métricas genéricas e OpenTelemetry).
- **Broker plugável**: SQS hoje. Para outro broker, basta implementar a interface `QueueTransport`.

## Instalação

```bash
npm i queuepact @aws-sdk/client-sqs
```

Um pacote só. `class-validator`, `class-transformer` e `reflect-metadata` são _peer dependencies_: o npm (7+) e o pnpm instalam sozinhos. Elas não vêm embutidas de propósito. Se o serviço tiver a própria cópia do class-validator (o NestJS, por exemplo, traz uma) e o pacote tivesse outra, o DTO seria decorado por uma e validado pela outra, e **qualquer payload passaria sem aviso**.

| Import                    | O que traz                                                                                                    | Precisa instalar                 |
| ------------------------- | ------------------------------------------------------------------------------------------------------------- | -------------------------------- |
| `queuepact`               | `defineQueue`, `QueueClient`, validação com class-validator, idempotência em memória, instrumentação, redrive | —                                |
| `queuepact/sqs`           | `SqsTransport`                                                                                                | `@aws-sdk/client-sqs`            |
| `queuepact/testing`       | `InMemoryTransport` para testar seus serviços sem SQS nem Docker                                              | —                                |
| `queuepact/redis`         | Store de idempotência em Redis (recebe o seu client ioredis/node-redis)                                       | — (usa o client que você já tem) |
| `queuepact/postgres`      | Store de idempotência (padrão inbox) e outbox                                                                 | — (usa o client que você já tem) |
| `queuepact/opentelemetry` | Tracing e métricas via OpenTelemetry                                                                          | `@opentelemetry/api`             |

## Começando

### 1. Defina o contrato

```ts
// contratos/pedido-criado.ts
import { defineQueue } from 'queuepact';
import { Type } from 'class-transformer';
import { IsDate, IsEmail, IsString } from 'class-validator';

export class PedidoCriadoDto {
  @IsString() pedidoId!: string;
  @IsEmail() emailCliente!: string;
  @IsDate() @Type(() => Date) criadoEm!: Date;
}

export const PedidoCriado = defineQueue({
  name: 'pedido-criado', // nome da fila no SQS (letras, números, - e _)
  schema: PedidoCriadoDto,
  version: 1,
  retry: { maxAttempts: 3, backoff: 'exponential', initialDelayMs: 1000, maxDelayMs: 60000 },
  deadLetter: true, // usa "pedido-criado-dlq"; pode ser um nome ou false
  idempotency: true, // ignora reentregas do mesmo envelope
  timeoutMs: 30_000, // handler mais lento que isso conta como falha
});
```

### 2. Publique e consuma

```ts
import 'reflect-metadata'; // fora do NestJS: antes de importar qualquer DTO
import { ClassValidatorMessageValidator, QueueClient } from 'queuepact';
import { RedisIdempotencyStore, fromIoredis } from 'queuepact/redis';
import { SqsTransport } from 'queuepact/sqs';
import Redis from 'ioredis';

const queue = new QueueClient({
  transport: new SqsTransport({ clientConfig: { region: 'sa-east-1' } }),
  validator: new ClassValidatorMessageValidator(),
  idempotencyStore: new RedisIdempotencyStore(fromIoredis(new Redis(process.env.REDIS_URL))),
});

// Valida antes de enviar: payload inválido lança MessageValidationError
await queue.publish(PedidoCriado, { pedidoId: 'p-1', emailCliente: 'a@b.com', criadoEm: new Date() });

// O handler recebe a instância do DTO já validada
await queue.consume(
  PedidoCriado,
  async (pedido, ctx) => {
    console.log(pedido.criadoEm instanceof Date, ctx.envelope.id, ctx.attempt);
  },
  { concurrency: 5 },
);

// No shutdown: para de buscar mensagens e espera as em andamento (até shutdownTimeoutMs)
await queue.close();
```

O logger padrão escreve no console a partir do nível `info` (ajuste com `QUEUEPACT_LOG_LEVEL=debug` ou passe o seu próprio em `logger`. O winston já tem a mesma assinatura `(mensagem, contexto)`; para o pino, que recebe o objeto primeiro, use `{ info: (m, c) => pino.info(c, m), ... }`).

Cada `consume()` assina só a fila daquele contrato. Um serviço consome apenas as filas que registrar, e publicar numa fila não exige consumir dela.

### 3. Usando dentro de uma aplicação NestJS

O pacote é Node puro, sem integração própria com frameworks. No NestJS, basta um provider que cria o `QueueClient` e registra os consumidores nos hooks de ciclo de vida:

```ts
@Injectable()
export class FilasService implements OnApplicationBootstrap, OnApplicationShutdown {
  readonly client = new QueueClient({
    transport: new SqsTransport({ clientConfig: { region: process.env.AWS_REGION } }),
    validator: new ClassValidatorMessageValidator(),
  });

  constructor(private readonly pedidos: PedidosHandler) {}

  async onApplicationBootstrap() {
    if (process.env.ROLE !== 'worker') return; // instâncias de API só publicam
    await this.client.consume(PedidoCriado, (pedido, ctx) => this.pedidos.handle(pedido, ctx), { concurrency: 5 });
  }

  onApplicationShutdown() {
    return this.client.close();
  }
}
```

Para publicar, injete o `FilasService` e chame `filas.client.publish(...)`. Lembre de chamar `app.enableShutdownHooks()` no `main.ts`.

## O que acontece com cada mensagem

| Situação                                                  | Resultado                                                       |
| --------------------------------------------------------- | --------------------------------------------------------------- |
| Handler termina sem erro                                  | `ack` (removida da fila)                                        |
| Handler lança erro ou estoura `timeoutMs`, com tentativas | `retry` com backoff                                             |
| Handler lança erro na última tentativa                    | DLQ com `reason: 'max-attempts'`                                |
| Handler lança `NonRetryableError`                         | DLQ imediatamente (`non-retryable`)                             |
| Payload não passa no DTO (ou upcaster falha)              | DLQ imediatamente (`validation`), com a lista de `issues`       |
| Corpo não é um envelope válido                            | DLQ imediatamente (`invalid-envelope`)                          |
| `type` diferente da fila, com `strictType: true`          | DLQ imediatamente (`unexpected-type`). Sem a opção, só warning  |
| Versão abaixo de `minVersion`                             | DLQ imediatamente (`unsupported-version`)                       |
| Versão acima da do consumidor (deploy em andamento)       | Adiada com backoff e, se persistir, DLQ (`unsupported-version`) |
| Já processada (idempotência)                              | `ack` sem rodar o handler                                       |
| Em processamento em outra instância (idempotência)        | Adiada, sem contar para a DLQ                                   |
| Fila com `deadLetter: false`                              | A mensagem é descartada, com log de erro                        |

O registro na DLQ (`DeadLetterRecord`) guarda a mensagem original, o motivo, o erro, a tentativa e a data.

## Idempotência

A entrega de filas é _at-least-once_: a mesma mensagem pode chegar mais de uma vez. Isso acontece quando o handler passa do visibility timeout, quando o ack falha depois do processamento, em retry do SDK na publicação, ou com a própria fila padrão do SQS.

Com `idempotency` no contrato, o core:

1. Reserva a chave antes do handler (por `lockTtlMs`, que expira sozinha se o processo morrer).
2. Se a chave já foi concluída, faz `ack` sem rodar o handler (evento `duplicate-skipped`).
3. Se outra instância está processando, adia sem contar a tentativa para a DLQ (evento `deferred`).
4. No sucesso, marca a chave como concluída por `ttlMs` (padrão 24h). Na falha, libera a chave para a próxima tentativa.

```ts
defineQueue({
  name: 'pagamento-aprovado',
  schema: PagamentoAprovadoDto,
  idempotency: {
    key: (envelope, payload) => payload.pagamentoId, // padrão: envelope.id
    ttlMs: 7 * 24 * 60 * 60 * 1000,
    lockTtlMs: 2 * 60 * 1000, // maior que o tempo do handler
  },
});
```

**Stores disponíveis:** `InMemoryIdempotencyStore` (testes ou uma instância só), `RedisIdempotencyStore` e `PostgresIdempotencyStore`. Os stores de Redis e Postgres recebem o client que o seu serviço já usa, sem que o pacote dependa de uma lib específica:

```ts
new RedisIdempotencyStore(fromIoredis(ioredisClient));
new RedisIdempotencyStore(fromNodeRedis(nodeRedisClient));
new PostgresIdempotencyStore(pgPool); // qualquer objeto com query(sql, params) => { rows }
```

**Exatamente uma vez no banco (padrão inbox).** O store reduz as duplicatas, mas se o handler gravar no banco e o processo cair antes de marcar a chave como concluída, a reentrega roda de novo. Para eliminar esse caso, grave a conclusão **na mesma transação** da escrita de negócio:

```ts
await queue.consume(PagamentoAprovado, async (pagamento, ctx) => {
  await db.transaction(async (tx) => {
    await tx.query('UPDATE pedidos SET pago = true WHERE id = $1', [pagamento.pedidoId]);
    await postgresStore.completeWith(tx, ctx.idempotencyKey!, 7 * 24 * 60 * 60 * 1000);
  });
});
```

Rode `PostgresIdempotencyStore.createTableSql()` na sua migration e `store.purgeExpired()` periodicamente.

## Outbox (não perder publicações)

Se o serviço grava no banco e cai antes do `publish`, o evento se perde. O outbox grava a mensagem na mesma transação, e um relay publica depois:

```ts
const outbox = new PostgresOutbox({ validator: new ClassValidatorMessageValidator() });

await db.transaction(async (tx) => {
  await tx.query('INSERT INTO pedidos ...');
  await outbox.add(tx, PedidoCriado, dto); // valida e grava; rollback descarta junto
});

// Em algum processo (pode ser o próprio worker):
const relay = new OutboxRelay({ db: pgPool, client: queueClient });
relay.start(); // e relay.stop() no shutdown
```

Várias instâncias de relay podem rodar ao mesmo tempo (`FOR UPDATE SKIP LOCKED`). Publicações com falha são reagendadas com backoff. Para filas FIFO com ordem estrita, rode um relay só. Tabela: `PostgresOutbox.createTableSql()`. Limpeza: `relay.purgePublished(ms)`.

## Observabilidade

O core não depende de nenhuma biblioteca de observabilidade. Ele expõe três pontos de extensão e você escolhe como ligá-los.

### 1. Instrumentações (`instrumentation: [...]`)

```ts
interface QueueInstrumentation {
  wrapPublish?(info, next): Promise<void>; // envolve o publish (spans, injetar headers)
  wrapProcess?(info, next): Promise<ProcessResult>; // envolve o processamento (spans, extrair contexto)
  onEvent?(event: QueueEvent): void; // eventos para métricas e logs
}
```

Eventos: `published`, `publish-failed`, `processed` (com `durationMs` e `ageMs`, a latência ponta a ponta), `retry-scheduled`, `dead-lettered`, `duplicate-skipped`, `deferred` e `transport-error`. Um erro dentro de uma instrumentação nunca afeta o processamento.

### 2. Métricas para qualquer backend

`createMetricsInstrumentation` transforma os eventos em métricas padronizadas. Você só adapta duas funções:

```ts
import client from 'prom-client';

const counters = new Map<string, client.Counter>();
const histograms = new Map<string, client.Histogram>();

const metrics = createMetricsInstrumentation({
  counter: (name, value, labels) => {
    if (!counters.has(name))
      counters.set(name, new client.Counter({ name, help: name, labelNames: Object.keys(labels) }));
    counters.get(name)!.inc(labels, value);
  },
  histogram: (name, value, labels) => {
    if (!histograms.has(name))
      histograms.set(name, new client.Histogram({ name, help: name, labelNames: Object.keys(labels) }));
    histograms.get(name)!.observe(labels, value);
  },
});
```

O mesmo vale para StatsD, Datadog (`dogstatsd`), CloudWatch EMF etc. As métricas geradas são:

- `queuepact_published_total`, `_publish_failures_total`, `_publish_duration_ms`
- `queuepact_processed_total{outcome}`, `_process_duration_ms{outcome}`, `_message_age_ms`
- `queuepact_retries_total`, `_dead_letters_total{reason}`, `_duplicates_total`, `_deferred_total{reason}`
- `queuepact_transport_errors_total{phase}`

### 3. OpenTelemetry

```ts
import { createOpenTelemetryInstrumentation } from 'queuepact/opentelemetry';

new QueueClient({ ..., instrumentation: [createOpenTelemetryInstrumentation()] });
```

- **Span `send <fila>` (PRODUCER):** o contexto é injetado no `envelope.headers` como `traceparent`.
- **Span `process <fila>` (CONSUMER):** é filho do span do produtor, então API → fila → worker fica num trace só. Publicações feitas dentro do handler continuam no mesmo trace.
- **Métricas:** as mesmas da seção anterior, via `Meter` do OTel.

O pacote depende só de `@opentelemetry/api`. O SDK, os exporters e o backend (Jaeger, Tempo, Datadog, Honeycomb, New Relic...) ficam a cargo do serviço.

### 4. `diagnostics_channel` (APMs)

Todo evento também é publicado no canal nativo `queuepact:event` (desligue com `diagnosticsChannel: false`). É o mesmo mecanismo que bibliotecas como undici usam para APMs se conectarem sem dependência:

```ts
import diagnosticsChannel from 'node:diagnostics_channel';
diagnosticsChannel.subscribe('queuepact:event', (event) => {
  /* ... */
});
```

### Correlação automática

Dentro de um handler, qualquer `publish` (mesmo em funções chamadas a partir dele) herda o `correlationId` da mensagem atual e grava o id dela em `causationId`. Em qualquer ponto do fluxo, `getCurrentMessageContext()` devolve a mensagem em processamento.

## Versionamento de contratos

```ts
// v1 tinha "total"; v2 renomeou para "valorCentavos"
export const PedidoCriado = defineQueue({
  name: 'pedido-criado',
  schema: PedidoCriadoV2Dto,
  version: 2,
  minVersion: 1, // abaixo disso: DLQ
  upcasters: {
    1: (v1) => ({ ...v1, valorCentavos: Math.round(v1.total * 100) }), // v1 → v2
  },
});
```

Mensagens antigas são convertidas antes da validação. Mensagens de versão **mais nova** que a do consumidor (produtor já atualizado, consumidor ainda não) são adiadas, para dar tempo ao deploy terminar.

## Timeouts e desligamento

- **`timeoutMs` no contrato:** o handler que passar do tempo conta como falha e entra no retry. O `ctx.signal` é abortado. Repasse o signal para `fetch`, queries etc. para cancelar o trabalho de fato.
- **`shutdownTimeoutMs` no `QueueClient` (padrão 30s):** o `close()` espera as mensagens em andamento por no máximo esse tempo. Depois aborta o `ctx.signal` delas e fecha mesmo assim.

## Publicação em lote

```ts
await queue.publishBatch(PedidoCriado, pedidos);
```

Valida todos os itens antes de enviar. Se algum for inválido, nada é publicado e o erro indica o índice (`[3].emailCliente`). No SQS, usa `SendMessageBatch` em blocos de 10. Falhas parciais lançam `BatchPublishError` com os índices que não foram publicados.

## Reprocessar a DLQ

```ts
import { redriveDeadLetters } from 'queuepact';

const result = await redriveDeadLetters({
  transport,
  deadLetterQueue: 'pedido-criado-dlq',
  reasons: ['max-attempts'], // opcional
  filter: (record) => record.failedAt > '2026-12-19', // opcional
  dryRun: true, // só conta
});
// { moved, skipped, unreadable }
```

O corpo original é republicado sem mudanças. O envelope mantém o id (a idempotência continua valendo) e a contagem de tentativas recomeça.

## Detalhes do SQS

- **Comandos usados:** o `ack` é `DeleteMessage`, o `retry(delay)` é `ChangeMessageVisibility` e a tentativa atual vem de `ApproximateReceiveCount`.
- **Heartbeat** (ligado por padrão): enquanto o handler roda, o visibility timeout é renovado na metade do tempo. O valor é lido da fila (`GetQueueAttributes`) ou de `visibilityTimeoutSeconds`.
- **Tamanho:** o limite é 1 MiB por mensagem (corpo + atributos) e por lote, validado no produtor (`MessageTooLargeError`). Configurável em `maxMessageBytes`.
- **DLQ:** é publicada explicitamente pelo pacote. Se quiser uma rede de segurança extra, configure também a _redrive policy_ da fila com `maxReceiveCount` **maior** que o `maxAttempts`.
- **URLs:** são resolvidas com `GetQueueUrl` pelo nome (com cache). Se os nomes na AWS forem diferentes, use `queueUrls: { 'pedido-criado': 'https://sqs...' }`.
- **Filas FIFO:** `fifo: true` exige `groupId` no `publish`, e o `id` do envelope vira o `MessageDeduplicationId`. O nome da fila FIFO no SQS precisa terminar em `.fifo`.
- **Erros no `ReceiveMessage`:** usam backoff exponencial (até 30s) e geram o evento `transport-error`.

## Contratos compartilhados entre serviços

Recomendação: mantenha os `defineQueue` e DTOs num pacote próprio de contratos (ex.: `@empresa/contratos-filas`), separado do código de cada serviço. Produtor e consumidor dependem dele, e mudanças de contrato ficam versionadas e revisadas num lugar só. Para mudanças incompatíveis, suba `version` e adicione um upcaster.

## Testes nos seus serviços

```ts
import { InMemoryTransport } from 'queuepact/testing';

const transport = new InMemoryTransport();
const queue = new QueueClient({ transport, validator: new ClassValidatorMessageValidator() });

await queue.consume(PedidoCriado, handler);
await queue.publish(PedidoCriado, dto);
await transport.idle(); // espera processar tudo
transport.peekJson<DeadLetterRecord>('pedido-criado-dlq'); // inspeciona a DLQ
```

## Extensões

**Novo broker:** implemente `QueueTransport` (veja `src/core/transport.ts`). Os métodos `publishBatch` e `receive` são opcionais, e o core se adapta. Validação, retry, DLQ, idempotência e instrumentação continuam iguais. Use `buildDeadLetterBody` para manter o mesmo formato na DLQ.

**Outra biblioteca de validação:** implemente `MessageValidator`. O tipo `Schema<T>` já aceita schemas com `_output` (como zod):

```ts
const zodValidator: MessageValidator = {
  async validate(schema, input) {
    const r = (schema as ZodType).safeParse(input);
    return r.success
      ? { ok: true, value: r.data }
      : { ok: false, issues: r.error.issues.map((i) => ({ path: i.path.join('.'), message: i.message })) };
  },
};
```

## Testando na prática (SQS local)

Com o container rodando (`docker compose up -d`), abra dois terminais:

```bash
npm run exemplo:consumidor             # terminal 1: escuta a fila (Ctrl+C mostra as métricas)
npm run exemplo:produtor               # terminal 2: publica os pedidos de exemplo
npm run exemplo:dlq                    # mostra e esvazia a DLQ
npm run exemplo:redrive -- --dry-run   # quantas voltariam da DLQ
npm run exemplo:redrive -- max-attempts
```

O produtor publica os seguintes casos:

- Pedidos válidos.
- Um pedido que falha e entra em retry.
- Um pedido com `NonRetryableError`.
- Um pedido inválido, bloqueado no produtor.
- Uma mensagem fora do contrato, que o consumidor manda para a DLQ.
- Um lote com `publishBatch`.
- Uma duplicata, que o consumidor ignora por idempotência.

O código está em `examples/pedidos/`.

## Desenvolvimento

```bash
npm install
npm test              # testes unitários (inclui Postgres real via PGlite, sem Docker)
npm run lint
npm run format        # prettier
npm run typecheck
npm run build

docker compose up -d  # SQS local (ElasticMQ) em http://localhost:9324
npm run test:sqs      # teste de integração contra o SQS local
```

O CI (`.github/workflows/ci.yml`) roda formatação, lint, typecheck, build, testes e o teste de integração com ElasticMQ, nas versões 20, 22 e 24 do Node.

### Requisitos para quem usa o pacote

- TypeScript com `experimentalDecorators` e `emitDecoratorMetadata` (o NestJS já vem assim).
- `class-validator`, `class-transformer` e `reflect-metadata` instalados no serviço. São `peerDependencies`, para todos usarem a mesma cópia dos metadados dos decorators.
- Fora do NestJS, `import 'reflect-metadata'` no ponto de entrada da aplicação, antes de importar qualquer DTO. Sem isso, o `@Type` do class-transformer quebra com `Reflect.getMetadata is not a function`.

## Estrutura do código

```
src/
  index.ts          → "queuepact" (core + validação)
  core/             → contratos, QueueClient, envelope, idempotência, instrumentação, redrive
  validation/       → ClassValidatorMessageValidator
  sqs/              → "queuepact/sqs"
  testing/          → "queuepact/testing"
  redis/            → "queuepact/redis"
  postgres/         → "queuepact/postgres"
  opentelemetry/    → "queuepact/opentelemetry"
test/               → testes, importando pelos mesmos caminhos públicos
examples/pedidos/   → produtor, consumidor, DLQ e redrive contra o SQS local
```

## Próximos passos

- Transport SNS para fan-out (um evento, várias filas).
- Build ESM além de CommonJS.
- Versionamento e publicação com Changesets.

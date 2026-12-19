/**
 * Contrato da fila: é este arquivo que produtor e consumidor compartilham.
 */
// Necessário fora do NestJS: o @Type do class-transformer usa metadados de reflexão
import 'reflect-metadata';
import { defineQueue } from 'queuepact';
import { Type } from 'class-transformer';
import { ArrayMinSize, IsDate, IsEmail, IsInt, IsString, Min, ValidateNested } from 'class-validator';

export class ItemPedidoDto {
  @IsString()
  produto!: string;

  @IsInt()
  @Min(1)
  quantidade!: number;
}

export class PedidoCriadoDto {
  @IsString()
  pedidoId!: string;

  @IsEmail()
  emailCliente!: string;

  @IsDate()
  @Type(() => Date)
  criadoEm!: Date;

  @ValidateNested({ each: true })
  @ArrayMinSize(1)
  @Type(() => ItemPedidoDto)
  itens!: ItemPedidoDto[];
}

export const PedidoCriado = defineQueue({
  name: 'pedido-criado',
  schema: PedidoCriadoDto,
  // Atraso fixo e curto para dar para ver as tentativas acontecendo no terminal
  retry: { maxAttempts: 3, backoff: 'fixed', initialDelayMs: 2_000 },
  deadLetter: true, // pedido-criado-dlq
  // Duplicatas (mesmo envelope.id) são confirmadas sem rodar o handler
  idempotency: true,
  // Handler que passar disso conta como falha e entra no retry
  timeoutMs: 10_000,
});

import {
  ClassValidatorMessageValidator,
  defineQueue,
  MessageValidationError,
  noopLogger,
  QueueClient,
} from 'queuepact';
import { InMemoryTransport } from 'queuepact/testing';
import { Type } from 'class-transformer';
import { ArrayMinSize, IsDate, IsEmail, IsInt, IsString, Min, ValidateNested } from 'class-validator';
import { describe, expect, it, vi } from 'vitest';

class ItemDto {
  @IsString()
  productId!: string;

  @IsInt()
  @Min(1)
  quantity!: number;
}

class OrderCreatedDto {
  @IsString()
  orderId!: string;

  @IsEmail()
  customerEmail!: string;

  @IsDate()
  @Type(() => Date)
  createdAt!: Date;

  @ValidateNested({ each: true })
  @ArrayMinSize(1)
  @Type(() => ItemDto)
  items!: ItemDto[];
}

const valid = {
  orderId: 'o-1',
  customerEmail: 'agata@example.com',
  createdAt: '2026-12-19T12:00:00.000Z',
  items: [{ productId: 'x', quantity: 2 }],
};

describe('ClassValidatorMessageValidator', () => {
  const validator = new ClassValidatorMessageValidator();

  it('turns JSON into an instance, including dates and nested objects', async () => {
    const result = await validator.validate(OrderCreatedDto, valid);
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.value).toBeInstanceOf(OrderCreatedDto);
    expect(result.value.createdAt).toBeInstanceOf(Date);
    expect(result.value.items[0]).toBeInstanceOf(ItemDto);
  });

  it('returns issues with the full path, including nested fields', async () => {
    const result = await validator.validate(OrderCreatedDto, {
      ...valid,
      customerEmail: 'not-an-email',
      items: [{ productId: 'x', quantity: 0 }],
    });
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.issues).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ path: 'customerEmail', constraint: 'isEmail' }),
        expect.objectContaining({ path: 'items.0.quantity', constraint: 'min' }),
      ]),
    );
  });

  it('rejects fields outside the DTO by default (forbidNonWhitelisted)', async () => {
    const result = await validator.validate(OrderCreatedDto, { ...valid, extraField: 1 });
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.issues[0]).toMatchObject({ path: 'extraField', constraint: 'whitelistValidation' });
  });

  it('only strips extra fields when forbidNonWhitelisted is off', async () => {
    const lenient = new ClassValidatorMessageValidator({ validator: { forbidNonWhitelisted: false } });
    const result = await lenient.validate(OrderCreatedDto, { ...valid, extraField: 1 });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.value).not.toHaveProperty('extraField');
  });

  it('does not mutate the original object (nor DTO instances passed by the producer)', async () => {
    const lenient = new ClassValidatorMessageValidator({ validator: { forbidNonWhitelisted: false } });
    const instance = Object.assign(new OrderCreatedDto(), {
      ...valid,
      createdAt: new Date(valid.createdAt),
      extra: 1,
    });
    const result = await lenient.validate(OrderCreatedDto, instance);
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.value).not.toBe(instance);
    expect(result.value).not.toHaveProperty('extra');
    expect(instance).toHaveProperty('extra', 1);
    expect(result.value.createdAt).toBeInstanceOf(Date);
  });

  it('rejects payloads that are not objects', async () => {
    for (const input of [null, 'text', 1, [valid]]) {
      const result = await validator.validate(OrderCreatedDto, input);
      expect(result.ok).toBe(false);
    }
  });

  it('does not accept a schema that is not a class', async () => {
    await expect(validator.validate({ _output: {} } as never, {})).rejects.toThrow(TypeError);
  });
});

describe('full flow with class-validator and the in-memory transport', () => {
  const OrderCreated = defineQueue({ name: 'order-created', schema: OrderCreatedDto });

  it('producer publishes a plain object and the consumer receives a DTO instance', async () => {
    const transport = new InMemoryTransport();
    const client = new QueueClient({ transport, validator: new ClassValidatorMessageValidator(), logger: noopLogger });
    const handler = vi.fn();
    await client.consume(OrderCreated, handler);

    await client.publish(OrderCreated, valid as unknown as OrderCreatedDto);
    await transport.idle();

    const received = handler.mock.calls[0][0] as OrderCreatedDto;
    expect(received).toBeInstanceOf(OrderCreatedDto);
    expect(received.createdAt.toISOString()).toBe(valid.createdAt);
    await client.close();
  });

  it('producer with an invalid payload gets a MessageValidationError with details', async () => {
    const client = new QueueClient({
      transport: new InMemoryTransport(),
      validator: new ClassValidatorMessageValidator(),
      logger: noopLogger,
    });
    const error = await client
      .publish(OrderCreated, { ...valid, items: [] } as unknown as OrderCreatedDto)
      .catch((e: unknown) => e);
    expect(error).toBeInstanceOf(MessageValidationError);
    expect((error as MessageValidationError).issues[0]).toMatchObject({ path: 'items', constraint: 'arrayMinSize' });
    await client.close();
  });
});

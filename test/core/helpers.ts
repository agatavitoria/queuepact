import type { MessageValidator, ValidationResult } from 'queuepact';

export class Order {
  id!: string;
  amount?: number;
}

/** Minimal validator to test the core without class-validator: requires { id: string }. */
export const fakeValidator: MessageValidator = {
  async validate<T>(_schema: unknown, input: unknown): Promise<ValidationResult<T>> {
    const value = input as Record<string, unknown>;
    if (!value || typeof value.id !== 'string') {
      return { ok: false, issues: [{ path: 'id', message: 'id must be a string', constraint: 'isString' }] };
    }
    return { ok: true, value: Object.assign(new Order(), value) as T };
  },
};

export function rawEnvelope(overrides: Record<string, unknown> = {}): string {
  return JSON.stringify({
    id: 'env-1',
    type: 'order-created',
    version: 1,
    occurredAt: new Date().toISOString(),
    payload: { id: '1' },
    ...overrides,
  });
}

export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

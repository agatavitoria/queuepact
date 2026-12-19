import { describe, expect, it } from 'vitest';
import { computeRetryDelay, defineQueue, DEFAULT_RETRY_POLICY } from 'queuepact';

class Dto {
  id!: string;
}

describe('defineQueue', () => {
  it('applies defaults: version 1, default retry and a <name>-dlq DLQ', () => {
    const q = defineQueue({ name: 'order-created', schema: Dto });
    expect(q.version).toBe(1);
    expect(q.retry).toEqual(DEFAULT_RETRY_POLICY);
    expect(q.deadLetterQueue).toBe('order-created-dlq');
    expect(q.fifo).toBe(false);
    expect(Object.isFrozen(q)).toBe(true);
  });

  it('accepts a custom DLQ name or no DLQ at all', () => {
    expect(defineQueue({ name: 'a', schema: Dto, deadLetter: 'errors' }).deadLetterQueue).toBe('errors');
    expect(defineQueue({ name: 'a', schema: Dto, deadLetter: false }).deadLetterQueue).toBeNull();
  });

  it('merges a partial retry policy with the default', () => {
    const q = defineQueue({ name: 'a', schema: Dto, retry: { maxAttempts: 5 } });
    expect(q.retry).toEqual({ ...DEFAULT_RETRY_POLICY, maxAttempts: 5 });
  });

  it('rejects invalid configuration', () => {
    expect(() => defineQueue({ name: '', schema: Dto })).toThrow(/name/);
    expect(() => defineQueue({ name: 'a', schema: Dto, retry: { maxAttempts: 0 } })).toThrow(/maxAttempts/);
  });
});

describe('computeRetryDelay', () => {
  it('is exponential with a cap', () => {
    const policy = { maxAttempts: 10, backoff: 'exponential' as const, initialDelayMs: 100, maxDelayMs: 500 };
    expect([1, 2, 3, 4, 5].map((a) => computeRetryDelay(policy, a))).toEqual([100, 200, 400, 500, 500]);
  });

  it('is fixed', () => {
    const policy = { maxAttempts: 10, backoff: 'fixed' as const, initialDelayMs: 250, maxDelayMs: 0 };
    expect(computeRetryDelay(policy, 1)).toBe(250);
    expect(computeRetryDelay(policy, 7)).toBe(250);
  });
});

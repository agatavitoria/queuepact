import { describe, expect, it, vi } from 'vitest';
import { createEnvelope, InvalidEnvelopeError, parseEnvelope, serializeEnvelope } from 'queuepact';

describe('envelope', () => {
  it('creates, serializes and parses back', () => {
    const envelope = createEnvelope({
      type: 'order-created',
      version: 2,
      payload: { id: '1' },
      correlationId: 'corr-1',
      headers: { source: 'api' },
    });
    expect(envelope.id).toMatch(/^[0-9a-f-]{36}$/);
    expect(new Date(envelope.occurredAt).toISOString()).toBe(envelope.occurredAt);
    expect(parseEnvelope(serializeEnvelope(envelope))).toEqual(envelope);
  });

  it('omits empty optional fields', () => {
    const envelope = createEnvelope({ type: 't', version: 1, payload: {}, headers: {} });
    expect(envelope).not.toHaveProperty('correlationId');
    expect(envelope).not.toHaveProperty('headers');
  });

  it('rejects invalid JSON and incomplete envelopes', () => {
    expect(() => parseEnvelope('not json')).toThrow(InvalidEnvelopeError);
    expect(() => parseEnvelope('[]')).toThrow(InvalidEnvelopeError);
    expect(() => parseEnvelope(JSON.stringify({ id: 'x', type: 't' }))).toThrow(/version, occurredAt, payload/);
  });
});

describe('createConsoleLogger', () => {
  it('respects the configured level', async () => {
    const { createConsoleLogger } = await import('queuepact');
    const debug = vi.spyOn(console, 'debug').mockImplementation(() => undefined);
    const info = vi.spyOn(console, 'info').mockImplementation(() => undefined);
    createConsoleLogger('info').debug('hidden');
    createConsoleLogger('info').info('visible');
    createConsoleLogger('debug').debug('visible');
    expect(debug).toHaveBeenCalledTimes(1);
    expect(info).toHaveBeenCalledTimes(1);
    debug.mockRestore();
    info.mockRestore();
  });
});

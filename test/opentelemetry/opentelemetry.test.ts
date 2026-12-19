import { context, propagation, SpanKind, SpanStatusCode, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import {
  AggregationTemporality,
  InMemoryMetricExporter,
  MeterProvider,
  PeriodicExportingMetricReader,
} from '@opentelemetry/sdk-metrics';
import { BasicTracerProvider, InMemorySpanExporter, SimpleSpanProcessor } from '@opentelemetry/sdk-trace-base';
import { defineQueue, noopLogger, QueueClient, type Envelope, type ValidationResult } from 'queuepact';
import { InMemoryTransport } from 'queuepact/testing';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createOpenTelemetryInstrumentation } from 'queuepact/opentelemetry';

const spans = new InMemorySpanExporter();
const metricExporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const metricReader = new PeriodicExportingMetricReader({ exporter: metricExporter, exportIntervalMillis: 60_000 });
const meterProvider = new MeterProvider({ readers: [metricReader] });
const tracerProvider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(spans)] });

beforeAll(() => {
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  trace.setGlobalTracerProvider(tracerProvider);
});
afterAll(async () => {
  trace.disable();
  context.disable();
  propagation.disable();
  await meterProvider.shutdown();
});
beforeEach(() => spans.reset());

class Dto {
  id!: string;
}
const validator = {
  async validate<T>(_s: unknown, input: unknown): Promise<ValidationResult<T>> {
    return { ok: true, value: input as T };
  },
};
const Orders = defineQueue({ name: 'orders', schema: Dto, retry: { maxAttempts: 1 } });
const Notifications = defineQueue({ name: 'notifications', schema: Dto });

function setup() {
  const transport = new InMemoryTransport();
  const client = new QueueClient({
    transport,
    validator,
    logger: noopLogger,
    instrumentation: [
      createOpenTelemetryInstrumentation({
        tracer: tracerProvider.getTracer('test'),
        meter: meterProvider.getMeter('test'),
      }),
    ],
  });
  return { transport, client };
}

describe('createOpenTelemetryInstrumentation', () => {
  it('puts producer and consumer in the same trace, including messages published inside the handler', async () => {
    const { transport, client } = setup();
    await client.consume(Orders, async (p) => {
      await client.publish(Notifications, { id: p.id });
    });

    const root = tracerProvider.getTracer('test').startSpan('http POST /orders');
    await context.with(trace.setSpan(context.active(), root), () => client.publish(Orders, { id: '1' }));
    root.end();
    await transport.idle();

    const finished = spans.getFinishedSpans();
    const byName = Object.fromEntries(finished.map((s) => [s.name, s]));
    expect(Object.keys(byName).sort()).toEqual([
      'http POST /orders',
      'process orders',
      'send notifications',
      'send orders',
    ]);

    const traceIds = new Set(finished.map((s) => s.spanContext().traceId));
    expect(traceIds.size).toBe(1);

    expect(byName['send orders'].kind).toBe(SpanKind.PRODUCER);
    expect(byName['process orders'].kind).toBe(SpanKind.CONSUMER);
    expect(byName['process orders'].parentSpanContext?.spanId).toBe(byName['send orders'].spanContext().spanId);
    expect(byName['send notifications'].parentSpanContext?.spanId).toBe(byName['process orders'].spanContext().spanId);
    expect(byName['process orders'].attributes).toMatchObject({
      'messaging.system': 'aws_sqs',
      'messaging.destination.name': 'orders',
      'queuepact.outcome': 'processed',
      'queuepact.attempt': 1,
    });

    const [envelope] = transport.peekJson<Envelope>('notifications');
    expect(envelope.headers?.traceparent).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-01$/);
    await client.close();
  });

  it('marks the span as an error when the message goes to the DLQ', async () => {
    const { transport, client } = setup();
    await client.consume(Orders, () => {
      throw new Error('broke');
    });
    await client.publish(Orders, { id: '1' });
    await transport.idle();

    const process = spans.getFinishedSpans().find((s) => s.name === 'process orders')!;
    expect(process.status).toMatchObject({ code: SpanStatusCode.ERROR, message: 'broke' });
    expect(process.attributes['queuepact.outcome']).toBe('dead-letter');
    expect(process.attributes['queuepact.reason']).toBe('max-attempts');
    await client.close();
  });

  it('records metrics on the Meter', async () => {
    const { transport, client } = setup();
    await client.consume(Orders, () => undefined);
    await client.publish(Orders, { id: '1' });
    await transport.idle();
    await metricReader.forceFlush();

    const names = metricExporter
      .getMetrics()
      .flatMap((r) => r.scopeMetrics.flatMap((s) => s.metrics.map((m) => m.descriptor.name)));
    expect(names).toEqual(
      expect.arrayContaining(['queuepact_published_total', 'queuepact_processed_total', 'queuepact_message_age_ms']),
    );
    await client.close();
  });
});

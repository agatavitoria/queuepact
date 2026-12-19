import {
  context,
  metrics,
  propagation,
  SpanKind,
  SpanStatusCode,
  trace,
  type Attributes,
  type Counter,
  type Histogram,
  type Meter,
  type TextMapSetter,
  type Tracer,
} from '@opentelemetry/api';
import {
  createMetricsInstrumentation,
  type MetricsRecorder,
  type ProcessResult,
  type QueueInstrumentation,
} from '../core';

export interface OpenTelemetryInstrumentationOptions {
  /** Padrão: trace.getTracer('queuepact'). */
  tracer?: Tracer;
  /** Padrão: metrics.getMeter('queuepact'). */
  meter?: Meter;
  /** Valor de messaging.system. Padrão: "aws_sqs". */
  messagingSystem?: string;
  /** Liga spans de publish/process e propagação de contexto. Padrão: true. */
  tracing?: boolean;
  /** Liga as métricas. Padrão: true. */
  metrics?: boolean;
  /** Prefixo das métricas. Padrão: "queuepact". */
  metricPrefix?: string;
}

const NAME = 'queuepact';

const headerSetter: TextMapSetter<Record<string, string>> = {
  set: (carrier, key, value) => {
    carrier[key] = value;
  },
};

const FAILED_OUTCOMES = new Set<ProcessResult['outcome']>(['retry', 'dead-letter', 'discarded']);

/**
 * Instrumentação OpenTelemetry. Depende apenas de @opentelemetry/api: o SDK, os exporters
 * e o backend (Jaeger, Tempo, Datadog, Honeycomb, New Relic...) ficam a cargo do serviço.
 *
 * - Span PRODUCER "send <fila>" no publish, com o contexto injetado nos headers do envelope (traceparent).
 * - Span CONSUMER "process <fila>" no consumo, filho do span do produtor. Publicações feitas
 *   dentro do handler ficam no mesmo trace.
 * - Métricas de createMetricsInstrumentation via Meter do OTel.
 */
export function createOpenTelemetryInstrumentation(
  options: OpenTelemetryInstrumentationOptions = {},
): QueueInstrumentation {
  const tracer = options.tracer ?? trace.getTracer(NAME);
  const system = options.messagingSystem ?? 'aws_sqs';
  const instrumentation: QueueInstrumentation = {};

  if (options.tracing ?? true) {
    instrumentation.wrapPublish = async (info, next) => {
      const attributes: Attributes = {
        'messaging.system': system,
        'messaging.destination.name': info.queue,
        'messaging.operation.type': 'send',
        'messaging.operation.name': info.envelopes.length > 1 ? 'publish_batch' : 'publish',
      };
      if (info.envelopes.length === 1) {
        attributes['messaging.message.id'] = info.envelopes[0].id;
        if (info.envelopes[0].correlationId) {
          attributes['messaging.message.conversation_id'] = info.envelopes[0].correlationId;
        }
      } else {
        attributes['messaging.batch.message_count'] = info.envelopes.length;
      }

      const span = tracer.startSpan(`send ${info.queue}`, { kind: SpanKind.PRODUCER, attributes });
      const spanContext = trace.setSpan(context.active(), span);
      for (const envelope of info.envelopes) {
        const headers = envelope.headers ?? {};
        propagation.inject(spanContext, headers, headerSetter);
        envelope.headers = headers;
      }

      try {
        await context.with(spanContext, next);
      } catch (error) {
        span.recordException(error as Error);
        span.setStatus({ code: SpanStatusCode.ERROR, message: (error as Error)?.message });
        throw error;
      } finally {
        span.end();
      }
    };

    instrumentation.wrapProcess = async (info, next) => {
      const parent = propagation.extract(context.active(), info.envelope?.headers ?? {});
      const attributes: Attributes = {
        'messaging.system': system,
        'messaging.destination.name': info.queue,
        'messaging.operation.type': 'process',
        'messaging.operation.name': 'process',
        'messaging.message.id': info.envelope?.id ?? info.messageId,
        'queuepact.broker_message_id': info.messageId,
        'queuepact.attempt': info.attempt,
      };
      if (info.envelope?.correlationId) attributes['messaging.message.conversation_id'] = info.envelope.correlationId;

      const span = tracer.startSpan(`process ${info.queue}`, { kind: SpanKind.CONSUMER, attributes }, parent);
      try {
        const result = await context.with(trace.setSpan(parent, span), next);
        span.setAttribute('queuepact.outcome', result.outcome);
        if (result.reason) span.setAttribute('queuepact.reason', result.reason);
        if (FAILED_OUTCOMES.has(result.outcome)) {
          span.setStatus({ code: SpanStatusCode.ERROR, message: result.error?.message ?? result.reason });
          if (result.error)
            span.addEvent('exception', {
              'exception.type': result.error.name,
              'exception.message': result.error.message,
            });
        }
        return result;
      } catch (error) {
        span.recordException(error as Error);
        span.setStatus({ code: SpanStatusCode.ERROR, message: (error as Error)?.message });
        throw error;
      } finally {
        span.end();
      }
    };
  }

  if (options.metrics ?? true) {
    const meter = options.meter ?? metrics.getMeter(NAME);
    const metricsInstrumentation = createMetricsInstrumentation(meterRecorder(meter), {
      prefix: options.metricPrefix,
    });
    instrumentation.onEvent = metricsInstrumentation.onEvent;
  }

  return instrumentation;
}

/** Adapta um Meter do OpenTelemetry para a interface MetricsRecorder do core. */
export function meterRecorder(meter: Meter): MetricsRecorder {
  const counters = new Map<string, Counter>();
  const histograms = new Map<string, Histogram>();
  return {
    counter(name, value, attributes) {
      let counter = counters.get(name);
      if (!counter) {
        counter = meter.createCounter(name);
        counters.set(name, counter);
      }
      counter.add(value, attributes);
    },
    histogram(name, value, attributes) {
      let histogram = histograms.get(name);
      if (!histogram) {
        histogram = meter.createHistogram(name, { unit: 'ms' });
        histograms.set(name, histogram);
      }
      histogram.record(value, attributes);
    },
  };
}

/**
 * Exemplo de métricas sem depender de nenhuma biblioteca: um MetricsRecorder
 * que só acumula em memória e imprime um resumo. Em produção, troque por
 * prom-client, StatsD, Datadog ou queuepact/opentelemetry.
 */
import { createMetricsInstrumentation, type QueueInstrumentation } from 'queuepact';

const contadores = new Map<string, number>();
const latencias = new Map<string, number[]>();

const chave = (name: string, attrs: Record<string, string>) =>
  `${name}{${Object.entries(attrs)
    .map(([k, v]) => `${k}="${v}"`)
    .join(',')}}`;

export const metricasEmMemoria: QueueInstrumentation = createMetricsInstrumentation({
  counter: (name, value, attrs) => {
    const k = chave(name, attrs);
    contadores.set(k, (contadores.get(k) ?? 0) + value);
  },
  histogram: (name, value, attrs) => {
    const k = chave(name, attrs);
    latencias.set(k, [...(latencias.get(k) ?? []), value]);
  },
});

export function imprimirResumo(): void {
  console.log('\n📊 Métricas da sessão');
  for (const [k, v] of [...contadores].sort()) console.log(`   ${k} ${v}`);
  for (const [k, valores] of [...latencias].sort()) {
    const media = valores.reduce((a, b) => a + b, 0) / valores.length;
    console.log(`   ${k} média=${media.toFixed(1)}ms n=${valores.length}`);
  }
}

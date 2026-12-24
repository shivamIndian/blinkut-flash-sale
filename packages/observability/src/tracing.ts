import { randomBytes } from 'node:crypto';
import { getLogContext } from './index';

export interface SpanRecord {
  traceId: string;
  spanId: string;
  parentSpanId?: string;
  name: string;
  service: string;
  startTimeUnixNano: string;
  endTimeUnixNano: string;
  status: 'OK' | 'ERROR';
  attributes: Record<string, string | number | boolean>;
}

const activeExporters = new Map<
  string,
  { endpoint: string; queue: SpanRecord[]; timer?: NodeJS.Timeout }
>();

export function generateSpanId(): string {
  return randomBytes(8).toString('hex');
}

export function generateTraceId(): string {
  return randomBytes(16).toString('hex');
}

export function buildTraceparent(traceId: string, spanId: string, sampled = true): string {
  return `00-${traceId}-${spanId}-${sampled ? '01' : '00'}`;
}

/**
 * Lightweight, Express-5/NestJS-11-compatible OTLP/HTTP JSON trace exporter.
 * Sends completed spans asynchronously to the OpenTelemetry Collector without blocking request paths.
 */
export function initOtlpTracer(serviceName: string, otlpBaseUrl?: string): void {
  if (!otlpBaseUrl || activeExporters.has(serviceName)) return;
  const endpoint = `${otlpBaseUrl.replace(/\/$/, '')}/v1/traces`;
  const state: { endpoint: string; queue: SpanRecord[]; timer?: NodeJS.Timeout } = {
    endpoint,
    queue: [],
  };
  state.timer = setInterval(() => {
    void flushSpans(serviceName);
  }, 2_000);
  state.timer.unref?.();
  activeExporters.set(serviceName, state);
}

export async function flushSpans(serviceName: string): Promise<void> {
  const state = activeExporters.get(serviceName);
  if (!state || state.queue.length === 0) return;
  const batch = state.queue.splice(0, state.queue.length);
  const payload = {
    resourceSpans: [
      {
        resource: {
          attributes: [{ key: 'service.name', value: { stringValue: serviceName } }],
        },
        scopeSpans: [
          {
            scope: { name: '@blinkut/observability' },
            spans: batch.map((s) => ({
              traceId: s.traceId,
              spanId: s.spanId,
              ...(s.parentSpanId ? { parentSpanId: s.parentSpanId } : {}),
              name: s.name,
              startTimeUnixNano: s.startTimeUnixNano,
              endTimeUnixNano: s.endTimeUnixNano,
              status: { code: s.status === 'OK' ? 1 : 2 },
              attributes: Object.entries(s.attributes).map(([key, v]) => ({
                key,
                value:
                  typeof v === 'number'
                    ? { intValue: Math.round(v) }
                    : typeof v === 'boolean'
                      ? { boolValue: v }
                      : { stringValue: v },
              })),
            })),
          },
        ],
      },
    ],
  };
  try {
    await fetch(state.endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(2_000),
    });
  } catch {
    // Non-blocking telemetry drop if collector is temporarily unreachable
  }
}

export function stopOtlpTracer(serviceName: string): void {
  const state = activeExporters.get(serviceName);
  if (!state) return;
  if (state.timer) clearInterval(state.timer);
  activeExporters.delete(serviceName);
}

export async function withSpan<T>(
  service: string,
  name: string,
  attributes: Record<string, string | number | boolean>,
  fn: (spanCtx: { traceId: string; spanId: string; traceparent: string }) => Promise<T>,
): Promise<T> {
  const ctx = getLogContext();
  const traceId = ctx?.trace_id ?? generateTraceId();
  const spanId = generateSpanId();
  const startNano = (BigInt(Date.now()) * 1_000_000n).toString();
  let status: 'OK' | 'ERROR' = 'OK';
  try {
    return await fn({ traceId, spanId, traceparent: buildTraceparent(traceId, spanId) });
  } catch (err) {
    status = 'ERROR';
    throw err;
  } finally {
    const exporter = activeExporters.get(service);
    if (exporter) {
      exporter.queue.push({
        traceId,
        spanId,
        name,
        service,
        startTimeUnixNano: startNano,
        endTimeUnixNano: (BigInt(Date.now()) * 1_000_000n).toString(),
        status,
        attributes: {
          ...attributes,
          ...(ctx?.correlation_id ? { 'correlation.id': ctx.correlation_id } : {}),
        },
      });
      if (exporter.queue.length > 500) {
        exporter.queue.splice(0, exporter.queue.length - 500);
      }
    }
  }
}

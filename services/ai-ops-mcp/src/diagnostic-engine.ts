import type {
  LogEntry,
  LokiQueryResult,
  PromQueryResult,
  ServiceHealthItem,
  TelemetryClient,
} from './telemetry-client';

export interface Hypothesis {
  cause: string;
  score: number;
  supporting_evidence: string[];
}

export interface IncidentDiagnosis {
  status: 'diagnosed' | 'inconclusive' | 'insufficient_evidence';
  question: string;
  observed_time_range: { start: string; end: string };
  evidence: Record<
    string,
    { value: number | null; available: boolean; query: string; error?: string }
  >;
  service_health: ServiceHealthItem[];
  log_examples: Array<{
    timestamp: string;
    service?: string;
    correlation_id?: string;
    line: string;
  }>;
  related_traces: string[];
  likely_root_cause: string | null;
  alternative_causes: string[];
  confidence: number;
  uncertainty_notes: string[];
  recommended_steps: string[];
}

function sumSamples(res: PromQueryResult): number | null {
  if (!res.available || res.samples.length === 0) return null;
  let total = 0;
  let found = false;
  for (const s of res.samples) {
    const val = Number(s.value[1]);
    if (Number.isFinite(val)) {
      total += val;
      found = true;
    }
  }
  return found ? Number(total.toFixed(4)) : null;
}

function maxSample(res: PromQueryResult): number | null {
  if (!res.available || res.samples.length === 0) return null;
  let best = -Infinity;
  for (const s of res.samples) {
    const val = Number(s.value[1]);
    if (Number.isFinite(val) && val > best) best = val;
  }
  return best === -Infinity ? null : Number(best.toFixed(4));
}

function resolveTimeWindow(
  question: string,
  start?: string,
  end?: string,
): { start: string; end: string } {
  if (start && end) return { start, end };
  const hhmm = question.match(/\b(\d{1,2}):(\d{2})\b/);
  if (hhmm && hhmm[1] && hhmm[2]) {
    const now = new Date();
    const target = new Date(
      Date.UTC(
        now.getUTCFullYear(),
        now.getUTCMonth(),
        now.getUTCDate(),
        Number(hhmm[1]),
        Number(hhmm[2]),
        0,
      ),
    );
    return {
      start: new Date(target.getTime() - 5 * 60_000).toISOString(),
      end: new Date(target.getTime() + 5 * 60_000).toISOString(),
    };
  }
  const now = Date.now();
  return {
    start: new Date(now - 15 * 60_000).toISOString(),
    end: new Date(now).toISOString(),
  };
}

export class DiagnosticEngine {
  constructor(private readonly telemetry: TelemetryClient) {}

  async queryMetrics(args: { promql: string; time?: string }): Promise<PromQueryResult> {
    return this.telemetry.queryPrometheus(args.promql, args.time);
  }

  async searchLogs(args: {
    query: string;
    start?: string;
    end?: string;
    limit?: number;
  }): Promise<LokiQueryResult> {
    return this.telemetry.queryLoki(args.query, {
      startIso: args.start,
      endIso: args.end,
      limit: args.limit,
    });
  }

  async getServiceHealth(): Promise<{ services: ServiceHealthItem[]; checked_at: string }> {
    const services = await this.telemetry.getServiceHealth();
    return { services, checked_at: new Date().toISOString() };
  }

  async getTraceByCorrelationId(args: {
    correlation_id: string;
    start?: string;
    end?: string;
  }): Promise<{
    correlation_id: string;
    available: boolean;
    timeline: Array<{ timestamp: string; service?: string; trace_id?: string; line: string }>;
    error?: string;
  }> {
    const escaped = args.correlation_id.replace(/["\\]/g, '');
    const res = await this.telemetry.queryLoki(`{service=~".+"} |= "${escaped}"`, {
      startIso: args.start,
      endIso: args.end,
      limit: 100,
    });
    return {
      correlation_id: args.correlation_id,
      available: res.available,
      error: res.error,
      timeline: res.entries.map((e: LogEntry) => ({
        timestamp: e.timestamp_iso,
        service: typeof e.parsed?.service === 'string' ? e.parsed.service : e.labels.service,
        trace_id: typeof e.parsed?.trace_id === 'string' ? e.parsed.trace_id : undefined,
        line: e.line,
      })),
    };
  }

  /**
   * Correlates REAL Prometheus metrics, REAL Loki logs, and LIVE service health checks.
   * NEVER fabricates telemetry or hardcoded diagnoses: returns status="insufficient_evidence"
   * whenever real backing telemetry is unreachable or empty.
   */
  async diagnoseIncident(args: {
    question: string;
    start?: string;
    end?: string;
  }): Promise<IncidentDiagnosis> {
    const window = resolveTimeWindow(args.question, args.start, args.end);

    const metricQueries: Record<string, string> = {
      checkout_error_rate:
        'sum(rate(http_requests_total{service="checkout-service",status_code=~"5.."}[2m]))',
      checkout_p99_latency_s:
        'histogram_quantile(0.99, sum(rate(http_request_duration_seconds_bucket{service="checkout-service"}[2m])) by (le))',
      payment_failure_rate: 'sum(rate(payments_total{outcome="failed"}[2m]))',
      webhook_sig_failure_rate: 'sum(rate(payment_webhook_signature_failures_total[2m]))',
      inventory_error_rate:
        'sum(rate(http_requests_total{service="inventory-service",status_code=~"5.."}[2m]))',
      inventory_p99_latency_s:
        'histogram_quantile(0.99, sum(rate(http_request_duration_seconds_bucket{service="inventory-service"}[2m])) by (le))',
      redis_fallback_rate: 'sum(rate(gateway_redis_fallback_total[2m]))',
      consumer_lag_max: 'max(consumer_lag)',
      outbox_lag_total: 'sum(outbox_lag_count)',
      outbox_oldest_age_s: 'max(outbox_oldest_age_seconds)',
      dlq_messages_5m: 'sum(increase(dlq_messages_total[5m]))',
      db_p99_latency_s:
        'histogram_quantile(0.99, sum(rate(db_query_duration_seconds_bucket[2m])) by (le))',
      load_shed_429_rate:
        'sum(rate(gateway_rate_limit_shed_total[2m])) + sum(rate(gateway_admission_shed_total[2m]))',
      inventory_oversell_count: 'sum(inventory_oversell_count)',
    };

    const entries = await Promise.all(
      Object.entries(metricQueries).map(
        async ([k, q]) => [k, await this.telemetry.queryPrometheus(q, window.end)] as const,
      ),
    );
    const [logsRes, health] = await Promise.all([
      this.telemetry.queryLoki(
        '{service=~".+"} |~ "(?i)(error|fail|timeout|unavailable|REDIS|DLQ|SEQUENCE_GAP)"',
        {
          startIso: window.start,
          endIso: window.end,
          limit: 40,
        },
      ),
      this.telemetry.getServiceHealth(),
    ]);

    const evidence: IncidentDiagnosis['evidence'] = {};
    let anyMetricValue = false;
    let anyPromAvailable = false;

    for (const [k, res] of entries) {
      if (res.available) anyPromAvailable = true;
      const val =
        k.includes('latency') || k.includes('oldest') || k.includes('max')
          ? maxSample(res)
          : sumSamples(res);
      if (val !== null) anyMetricValue = true;
      evidence[k] = {
        value: val,
        available: res.available,
        query: res.query,
        ...(res.error ? { error: res.error } : {}),
      };
    }

    const logExamples = logsRes.entries.slice(0, 10).map((e) => ({
      timestamp: e.timestamp_iso,
      service: typeof e.parsed?.service === 'string' ? e.parsed.service : e.labels.service,
      correlation_id:
        typeof e.parsed?.correlation_id === 'string' ? e.parsed.correlation_id : undefined,
      line: e.line,
    }));

    const relatedTraces = [
      ...new Set(
        logsRes.entries
          .map((e) => (typeof e.parsed?.trace_id === 'string' ? e.parsed.trace_id : null))
          .filter((t): t is string => t !== null),
      ),
    ];

    const uncertaintyNotes: string[] = [];
    if (!anyPromAvailable) uncertaintyNotes.push('Prometheus backend was unreachable.');
    if (!logsRes.available) uncertaintyNotes.push('Loki backend was unreachable.');
    if (anyPromAvailable && !anyMetricValue)
      uncertaintyNotes.push('Prometheus returned zero matching samples for this time window.');
    if (logsRes.available && logsRes.entries.length === 0)
      uncertaintyNotes.push('Loki returned zero matching error log lines for this time window.');

    // Anti-fabrication gate: NEVER invent a diagnosis without actual telemetry evidence!
    if (!anyMetricValue && logsRes.entries.length === 0) {
      return {
        status: 'insufficient_evidence',
        question: args.question,
        observed_time_range: window,
        evidence,
        service_health: health,
        log_examples: [],
        related_traces: [],
        likely_root_cause: null,
        alternative_causes: [],
        confidence: 0,
        uncertainty_notes: uncertaintyNotes,
        recommended_steps: [
          'Verify Prometheus and Loki endpoints are reachable and scraping all services.',
          'Check that the requested time window overlaps collected telemetry.',
        ],
      };
    }

    const val = (k: string) => evidence[k]?.value ?? 0;
    const unhealthyServices = health.filter((s) => s.status !== 'ok').map((s) => s.service);
    const hypotheses: Hypothesis[] = [];

    // Hypothesis: Oversell (P0)
    if (val('inventory_oversell_count') > 0) {
      hypotheses.push({
        cause: `Inventory invariant violation detected (inventory_oversell_count=${val('inventory_oversell_count')}).`,
        score: 100,
        supporting_evidence: [`inventory_oversell_count=${val('inventory_oversell_count')}`],
      });
    }

    // Hypothesis: Payment failure / provider issue
    const payFailRate = val('payment_failure_rate');
    const payLogs = logExamples.filter((l) => /payment|declin|refund/i.test(l.line)).length;
    if (payFailRate > 0.1 || payLogs >= 2) {
      hypotheses.push({
        cause: `Payment provider failure spike (payment_failure_rate=${payFailRate}/s, payment_error_logs=${payLogs}).`,
        score: (payFailRate > 0.1 ? 65 : 25) + Math.min(25, payLogs * 8),
        supporting_evidence: [
          `payment_failure_rate=${payFailRate}/s`,
          ...(val('checkout_error_rate') > 0
            ? [`checkout_error_rate=${val('checkout_error_rate')}/s`]
            : []),
          ...(payLogs > 0 ? [`${payLogs} matching payment error log lines`] : []),
        ],
      });
    }

    // Hypothesis: Inventory service outage or latency
    const invErr = val('inventory_error_rate');
    const invLat = val('inventory_p99_latency_s');
    const invUnhealthy = unhealthyServices.includes('inventory-service');
    if (invErr > 0.05 || invLat > 0.8 || invUnhealthy) {
      hypotheses.push({
        cause: `Inventory Service degradation/unavailability (error_rate=${invErr}/s, p99=${invLat}s, unhealthy=${invUnhealthy}).`,
        score: (invUnhealthy ? 70 : 0) + (invErr > 0.05 ? 40 : 0) + (invLat > 0.8 ? 30 : 0),
        supporting_evidence: [
          `inventory_error_rate=${invErr}/s`,
          `inventory_p99_latency_s=${invLat}s`,
          ...(invUnhealthy ? ['inventory-service /health/ready unhealthy'] : []),
        ],
      });
    }

    // Hypothesis: Redis degradation / fallback
    const redisFallback = val('redis_fallback_rate');
    const redisLogHits = logExamples.filter((l) => /redis/i.test(l.line)).length;
    const redisDegraded = health.some((s) => s.checks?.redis?.status === 'error');
    if (redisFallback > 0 || redisDegraded || redisLogHits >= 2) {
      hypotheses.push({
        cause: `Redis unavailability causing gateway fallback & cache misses (fallback_rate=${redisFallback}/s, redis_degraded=${redisDegraded}).`,
        score:
          (redisDegraded ? 60 : 0) + (redisFallback > 0 ? 45 : 0) + Math.min(20, redisLogHits * 5),
        supporting_evidence: [
          `redis_fallback_rate=${redisFallback}/s`,
          ...(redisDegraded ? ['Redis dependency check failed in /health/ready'] : []),
        ],
      });
    }

    // Hypothesis: Broker / Outbox / Consumer lag
    const outboxLag = val('outbox_lag_total');
    const consumerLag = val('consumer_lag_max');
    const dlq = val('dlq_messages_5m');
    if (outboxLag > 50 || consumerLag > 50 || dlq > 0) {
      hypotheses.push({
        cause: `Event broker / outbox publishing delay (outbox_lag=${outboxLag}, consumer_lag=${consumerLag}, dlq_5m=${dlq}).`,
        score: (outboxLag > 50 ? 40 : 0) + (consumerLag > 50 ? 40 : 0) + (dlq > 0 ? 30 : 0),
        supporting_evidence: [
          `outbox_lag_total=${outboxLag}`,
          `consumer_lag_max=${consumerLag}`,
          `dlq_messages_5m=${dlq}`,
        ],
      });
    }

    // Hypothesis: Database latency
    const dbLat = val('db_p99_latency_s');
    if (dbLat > 0.5) {
      hypotheses.push({
        cause: `PostgreSQL query latency spike (db_p99_latency_s=${dbLat}s).`,
        score: 50,
        supporting_evidence: [`db_p99_latency_s=${dbLat}s`],
      });
    }

    // Hypothesis: Flash-sale overload / load shedding
    const shedRate = val('load_shed_429_rate');
    if (shedRate > 1) {
      hypotheses.push({
        cause: `Flash-sale traffic spike triggering rate/admission load shedding (${shedRate}/s).`,
        score: 35,
        supporting_evidence: [`load_shed_429_rate=${shedRate}/s`],
      });
    }

    hypotheses.sort((a, b) => b.score - a.score);
    const top = hypotheses[0];

    if (!top) {
      return {
        status: 'inconclusive',
        question: args.question,
        observed_time_range: window,
        evidence,
        service_health: health,
        log_examples: logExamples,
        related_traces: relatedTraces,
        likely_root_cause: null,
        alternative_causes: [],
        confidence: 0.2,
        uncertainty_notes: [
          ...uncertaintyNotes,
          'Telemetry was collected, but no single failure threshold was clearly exceeded.',
        ],
        recommended_steps: [
          'Inspect raw log examples and correlation IDs above.',
          'Expand the observed time window if the spike occurred earlier.',
        ],
      };
    }

    const totalSources =
      (anyPromAvailable ? 1 : 0) + (logsRes.available ? 1 : 0) + (health.length > 0 ? 1 : 0);
    const confidence = Number(
      Math.min(0.95, 0.35 + (top.score / 150) * 0.4 + (totalSources / 3) * 0.2).toFixed(2),
    );

    return {
      status: 'diagnosed',
      question: args.question,
      observed_time_range: window,
      evidence,
      service_health: health,
      log_examples: logExamples,
      related_traces: relatedTraces,
      likely_root_cause: top.cause,
      alternative_causes: hypotheses.slice(1, 4).map((h) => h.cause),
      confidence,
      uncertainty_notes: uncertaintyNotes,
      recommended_steps: [
        `Inspect correlation IDs / traces from log_examples (${
          logExamples
            .slice(0, 3)
            .map((l) => l.correlation_id)
            .filter(Boolean)
            .join(', ') || 'see logs'
        }).`,
        'Check /health/ready for any degraded or unreachable service listed above.',
        'Verify alert rules and recent config/deployment changes matching the observed time range.',
      ],
    };
  }
}

export const MCP_TOOL_DEFINITIONS = [
  {
    name: 'query_metrics',
    description: 'Query live Prometheus PromQL metrics.',
    inputSchema: {
      type: 'object',
      required: ['promql'],
      properties: {
        promql: { type: 'string' },
        time: { type: 'string' },
      },
    },
  },
  {
    name: 'search_logs',
    description: 'Search structured JSON logs in Loki using LogQL.',
    inputSchema: {
      type: 'object',
      required: ['query'],
      properties: {
        query: { type: 'string' },
        start: { type: 'string' },
        end: { type: 'string' },
        limit: { type: 'number' },
      },
    },
  },
  {
    name: 'get_service_health',
    description: 'Probe live /health/ready endpoints across Blinkut services.',
    inputSchema: { type: 'object', properties: {} },
  },
  {
    name: 'get_trace_by_correlation_id',
    description: 'Reconstruct cross-service timeline from real logs by correlation_id.',
    inputSchema: {
      type: 'object',
      required: ['correlation_id'],
      properties: {
        correlation_id: { type: 'string' },
        start: { type: 'string' },
        end: { type: 'string' },
      },
    },
  },
  {
    name: 'diagnose_incident',
    description:
      'Correlate real Prometheus metrics, Loki logs, and service health to diagnose an incident without fabrication.',
    inputSchema: {
      type: 'object',
      required: ['question'],
      properties: {
        question: { type: 'string' },
        start: { type: 'string' },
        end: { type: 'string' },
      },
    },
  },
] as const;

import http from 'node:http';
import { TelemetryClient } from '../src/telemetry-client';
import { DiagnosticEngine } from '../src/diagnostic-engine';

describe('Stage 8 — AI Ops MCP Evidence-First Diagnostic Engine', () => {
  let promServer: http.Server;
  let lokiServer: http.Server;
  let invHealthServer: http.Server;
  let catHealthServer: http.Server;

  let promUrl: string;
  let lokiUrl: string;
  let invUrl: string;
  let catUrl: string;

  let metricsMap: Record<string, number> = {};
  let logsList: Array<{ tsNs: string; service: string; line: string }> = [];
  let invHealthy = true;
  let redisHealthy = true;
  let promDown = false;
  let lokiDown = false;

  beforeAll(async () => {
    promServer = http.createServer((req, res) => {
      if (promDown) {
        res.statusCode = 503;
        res.end('unavailable');
        return;
      }
      const parsed = new URL(req.url ?? '/', 'http://127.0.0.1');
      const query = parsed.searchParams.get('query') ?? '';
      res.setHeader('content-type', 'application/json');

      let matchedVal: number | null = null;
      for (const [needle, val] of Object.entries(metricsMap)) {
        if (query.includes(needle)) {
          matchedVal = val;
          break;
        }
      }
      res.end(
        JSON.stringify({
          status: 'success',
          data: {
            resultType: 'vector',
            result:
              matchedVal !== null
                ? [
                    {
                      metric: { query },
                      value: [Math.floor(Date.now() / 1000), String(matchedVal)],
                    },
                  ]
                : [],
          },
        }),
      );
    });
    await new Promise<void>((r) => promServer.listen(0, '127.0.0.1', r));
    promUrl = `http://127.0.0.1:${(promServer.address() as { port: number }).port}`;

    lokiServer = http.createServer((req, res) => {
      if (lokiDown) {
        res.statusCode = 503;
        res.end('unavailable');
        return;
      }
      const parsed = new URL(req.url ?? '/', 'http://127.0.0.1');
      const logql = parsed.searchParams.get('query') ?? '';
      const exactMatch = logql.match(/\|=\s*"([^"]+)"/)?.[1];
      const filtered = exactMatch ? logsList.filter((l) => l.line.includes(exactMatch)) : logsList;

      res.setHeader('content-type', 'application/json');
      res.end(
        JSON.stringify({
          status: 'success',
          data: {
            resultType: 'streams',
            result: filtered.map((l) => ({
              stream: { service: l.service },
              values: [[l.tsNs, l.line]],
            })),
          },
        }),
      );
    });
    await new Promise<void>((r) => lokiServer.listen(0, '127.0.0.1', r));
    lokiUrl = `http://127.0.0.1:${(lokiServer.address() as { port: number }).port}`;

    invHealthServer = http.createServer((_req, res) => {
      res.setHeader('content-type', 'application/json');
      res.statusCode = invHealthy ? 200 : 503;
      res.end(
        JSON.stringify({
          status: invHealthy ? 'ok' : 'error',
          checks: { inventory_db: { status: invHealthy ? 'ok' : 'error' } },
        }),
      );
    });
    await new Promise<void>((r) => invHealthServer.listen(0, '127.0.0.1', r));
    invUrl = `http://127.0.0.1:${(invHealthServer.address() as { port: number }).port}`;

    catHealthServer = http.createServer((_req, res) => {
      res.setHeader('content-type', 'application/json');
      res.statusCode = 200;
      res.end(
        JSON.stringify({
          status: redisHealthy ? 'ok' : 'degraded',
          checks: {
            catalog_db: { status: 'ok' },
            redis: { status: redisHealthy ? 'ok' : 'error' },
          },
        }),
      );
    });
    await new Promise<void>((r) => catHealthServer.listen(0, '127.0.0.1', r));
    catUrl = `http://127.0.0.1:${(catHealthServer.address() as { port: number }).port}`;
  });

  afterAll(async () => {
    await Promise.all([
      new Promise((r) => promServer.close(r)),
      new Promise((r) => lokiServer.close(r)),
      new Promise((r) => invHealthServer.close(r)),
      new Promise((r) => catHealthServer.close(r)),
    ]);
  });

  beforeEach(() => {
    metricsMap = {};
    logsList = [];
    invHealthy = true;
    redisHealthy = true;
    promDown = false;
    lokiDown = false;
  });

  function createEngine() {
    return new DiagnosticEngine(
      new TelemetryClient({
        prometheusUrl: promUrl,
        lokiUrl: lokiUrl,
        services: [
          { name: 'inventory-service', url: invUrl },
          { name: 'catalog-service', url: catUrl },
        ],
      }),
    );
  }

  it('1. Refuses to fabricate a diagnosis when telemetry backends are unreachable or empty', async () => {
    promDown = true;
    lokiDown = true;
    const engine = createEngine();
    const res = await engine.diagnoseIncident({
      question: 'Why did checkout errors spike at 20:03?',
    });
    expect(res.status).toBe('insufficient_evidence');
    expect(res.likely_root_cause).toBeNull();
    expect(res.confidence).toBe(0);
    expect(res.uncertainty_notes.length).toBeGreaterThanOrEqual(2);
  });

  it('2. Diagnoses a controlled payment failure spike from real metrics and logs', async () => {
    const tsNs = (BigInt(Date.now()) * 1_000_000n).toString();
    metricsMap = {
      'checkout-service': 1.8,
      'payments_total{outcome="failed"}': 2.4,
      gateway_redis_fallback_total: 0,
      outbox_lag_count: 2,
    };
    logsList = [
      {
        tsNs,
        service: 'payment-service',
        line: JSON.stringify({
          service: 'payment-service',
          correlation_id: 'corr-pay-1',
          trace_id: 'tr-111',
          msg: 'payment failed CARD_DECLINED',
        }),
      },
      {
        tsNs,
        service: 'payment-service',
        line: JSON.stringify({
          service: 'payment-service',
          correlation_id: 'corr-pay-2',
          trace_id: 'tr-222',
          msg: 'payment failed INSUFFICIENT_FUNDS',
        }),
      },
    ];

    const engine = createEngine();
    const res = await engine.diagnoseIncident({
      question: 'Why did checkout errors spike at 20:03?',
    });
    expect(res.status).toBe('diagnosed');
    expect(res.likely_root_cause).toMatch(/Payment provider failure spike/i);
    expect(res.evidence.payment_failure_rate?.value).toBe(2.4);
    expect(res.related_traces).toEqual(expect.arrayContaining(['tr-111', 'tr-222']));
    expect(res.confidence).toBeGreaterThan(0.5);
  });

  it('3. Diagnoses Inventory Service outage when health check fails & inventory 5xx rises', async () => {
    invHealthy = false;
    metricsMap = {
      'inventory-service': 3.2,
      'checkout-service': 2.5,
    };
    const engine = createEngine();
    const res = await engine.diagnoseIncident({
      question: 'Why did checkout errors spike at 20:03?',
    });
    expect(res.status).toBe('diagnosed');
    expect(res.likely_root_cause).toMatch(/Inventory Service degradation/i);
  });

  it('4. Diagnoses Redis outage and outbox/DLQ backlog from live signals', async () => {
    redisHealthy = false;
    metricsMap = {
      gateway_redis_fallback_total: 4.5,
      outbox_lag_count: 150,
      dlq_messages_total: 3,
    };
    const engine = createEngine();
    const res = await engine.diagnoseIncident({ question: 'What is degraded right now?' });
    expect(res.status).toBe('diagnosed');
    expect(res.likely_root_cause).toMatch(/Redis unavailability/i);
    expect(res.alternative_causes.some((c) => /outbox|broker/i.test(c))).toBe(true);
  });

  it('5. Reconstructs cross-service timeline via get_trace_by_correlation_id', async () => {
    const baseNs = BigInt(Date.now()) * 1_000_000n;
    logsList = [
      {
        tsNs: (baseNs + 2_000_000n).toString(),
        service: 'checkout-service',
        line: JSON.stringify({
          service: 'checkout-service',
          correlation_id: 'corr-trace-99',
          trace_id: 'tr-99',
          msg: 'order_created',
        }),
      },
      {
        tsNs: baseNs.toString(),
        service: 'api-gateway',
        line: JSON.stringify({
          service: 'api-gateway',
          correlation_id: 'corr-trace-99',
          trace_id: 'tr-99',
          msg: 'request_received',
        }),
      },
    ];
    const engine = createEngine();
    const trace = await engine.getTraceByCorrelationId({ correlation_id: 'corr-trace-99' });
    expect(trace.available).toBe(true);
    expect(trace.timeline.map((t) => t.service)).toEqual(['api-gateway', 'checkout-service']);
  });
});

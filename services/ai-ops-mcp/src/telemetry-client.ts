export interface PromSample {
  metric: Record<string, string>;
  value: [number, string];
}

export interface PromQueryResult {
  available: boolean;
  source_url: string;
  query: string;
  samples: PromSample[];
  error?: string;
}

export interface LogEntry {
  timestamp_ns: string;
  timestamp_iso: string;
  line: string;
  parsed?: Record<string, unknown>;
  labels: Record<string, string>;
}

export interface LokiQueryResult {
  available: boolean;
  source_url: string;
  query: string;
  entries: LogEntry[];
  error?: string;
}

export interface ServiceHealthItem {
  service: string;
  url: string;
  reachable: boolean;
  status: 'ok' | 'degraded' | 'error' | 'unreachable';
  http_status?: number;
  checks?: Record<string, { status: string; latency_ms?: number; message?: string }>;
  error?: string;
}

export interface TelemetryConfig {
  prometheusUrl: string;
  lokiUrl: string;
  services: Array<{ name: string; url: string }>;
}

export class TelemetryClient {
  constructor(private readonly cfg: TelemetryConfig) {}

  async queryPrometheus(promql: string, timeIso?: string): Promise<PromQueryResult> {
    const params = new URLSearchParams({ query: promql });
    if (timeIso) {
      params.set('time', String(Math.floor(new Date(timeIso).getTime() / 1000)));
    }
    const url = `${this.cfg.prometheusUrl.replace(/\/$/, '')}/api/v1/query?${params.toString()}`;
    try {
      const resp = await fetch(url, { signal: AbortSignal.timeout(4_000) });
      if (!resp.ok) {
        return {
          available: false,
          source_url: url,
          query: promql,
          samples: [],
          error: `HTTP ${resp.status}`,
        };
      }
      const body = (await resp.json()) as {
        status: string;
        data?: { result?: PromSample[] };
        error?: string;
      };
      if (body.status !== 'success') {
        return {
          available: false,
          source_url: url,
          query: promql,
          samples: [],
          error: body.error ?? 'Prometheus query failed',
        };
      }
      return {
        available: true,
        source_url: url,
        query: promql,
        samples: body.data?.result ?? [],
      };
    } catch (err) {
      return {
        available: false,
        source_url: url,
        query: promql,
        samples: [],
        error: err instanceof Error ? err.message : String(err),
      };
    }
  }

  async queryLoki(
    logql: string,
    opts?: { startIso?: string; endIso?: string; limit?: number },
  ): Promise<LokiQueryResult> {
    const endNs = opts?.endIso
      ? BigInt(new Date(opts.endIso).getTime()) * 1_000_000n
      : BigInt(Date.now()) * 1_000_000n;
    const startNs = opts?.startIso
      ? BigInt(new Date(opts.startIso).getTime()) * 1_000_000n
      : endNs - 900n * 1_000_000_000n;
    const params = new URLSearchParams({
      query: logql,
      start: startNs.toString(),
      end: endNs.toString(),
      limit: String(opts?.limit ?? 50),
    });
    const url = `${this.cfg.lokiUrl.replace(/\/$/, '')}/loki/api/v1/query_range?${params.toString()}`;
    try {
      const resp = await fetch(url, { signal: AbortSignal.timeout(4_000) });
      if (!resp.ok) {
        return {
          available: false,
          source_url: url,
          query: logql,
          entries: [],
          error: `HTTP ${resp.status}`,
        };
      }
      const body = (await resp.json()) as {
        status: string;
        data?: {
          result?: Array<{ stream: Record<string, string>; values: Array<[string, string]> }>;
        };
      };
      const entries: LogEntry[] = [];
      for (const stream of body.data?.result ?? []) {
        for (const [tsNs, line] of stream.values) {
          let parsed: Record<string, unknown> | undefined;
          try {
            parsed = JSON.parse(line) as Record<string, unknown>;
          } catch {
            // plain text log line
          }
          const ms = Number(BigInt(tsNs) / 1_000_000n);
          entries.push({
            timestamp_ns: tsNs,
            timestamp_iso: new Date(ms).toISOString(),
            line,
            parsed,
            labels: stream.stream,
          });
        }
      }
      entries.sort((a, b) => (BigInt(a.timestamp_ns) < BigInt(b.timestamp_ns) ? -1 : 1));
      return { available: true, source_url: url, query: logql, entries };
    } catch (err) {
      return {
        available: false,
        source_url: url,
        query: logql,
        entries: [],
        error: err instanceof Error ? err.message : String(err),
      };
    }
  }

  async getServiceHealth(): Promise<ServiceHealthItem[]> {
    return Promise.all(
      this.cfg.services.map(async (svc): Promise<ServiceHealthItem> => {
        const url = `${svc.url.replace(/\/$/, '')}/health/ready`;
        try {
          const resp = await fetch(url, { signal: AbortSignal.timeout(3_000) });
          const body = (await resp.json().catch(() => ({}))) as {
            status?: 'ok' | 'degraded' | 'error';
            checks?: ServiceHealthItem['checks'];
          };
          return {
            service: svc.name,
            url,
            reachable: true,
            http_status: resp.status,
            status: body.status ?? (resp.ok ? 'ok' : 'error'),
            checks: body.checks,
          };
        } catch (err) {
          return {
            service: svc.name,
            url,
            reachable: false,
            status: 'unreachable',
            error: err instanceof Error ? err.message : String(err),
          };
        }
      }),
    );
  }
}

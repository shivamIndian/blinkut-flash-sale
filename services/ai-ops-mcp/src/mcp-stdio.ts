import readline from 'node:readline';
import { AiOpsMcpEnvSchema, loadConfig } from '@blinkut/config';
import { TelemetryClient } from './telemetry-client';
import { DiagnosticEngine, MCP_TOOL_DEFINITIONS } from './diagnostic-engine';

/**
 * Minimal spec-compliant MCP JSON-RPC 2.0 stdio transport server.
 * Works offline with zero external LLM API keys and queries real Prometheus, Loki, and /health/ready endpoints.
 */
const config = loadConfig(AiOpsMcpEnvSchema);
const telemetry = new TelemetryClient({
  prometheusUrl: config.PROMETHEUS_URL,
  lokiUrl: config.LOKI_URL,
  services: [
    { name: 'catalog-service', url: config.CATALOG_SERVICE_URL },
    { name: 'inventory-service', url: config.INVENTORY_SERVICE_URL },
    { name: 'checkout-service', url: config.CHECKOUT_SERVICE_URL },
    { name: 'payment-service', url: config.PAYMENT_SERVICE_URL },
    { name: 'notification-worker', url: config.NOTIFICATION_SERVICE_URL },
  ],
});
const engine = new DiagnosticEngine(telemetry);

function send(msg: Record<string, unknown>): void {
  process.stdout.write(`${JSON.stringify(msg)}\n`);
}

async function handleRequest(req: {
  id?: unknown;
  method?: string;
  params?: Record<string, unknown>;
}) {
  if (req.method === 'initialize') {
    return send({
      jsonrpc: '2.0',
      id: req.id,
      result: {
        protocolVersion: '2024-11-05',
        serverInfo: { name: 'blinkut-ai-ops-mcp', version: '1.0.0' },
        capabilities: { tools: {} },
      },
    });
  }
  if (req.method === 'tools/list') {
    return send({ jsonrpc: '2.0', id: req.id, result: { tools: MCP_TOOL_DEFINITIONS } });
  }
  if (req.method === 'tools/call') {
    const name = String(req.params?.name ?? '');
    const args = (req.params?.arguments ?? {}) as Record<string, unknown>;
    let data: unknown;
    if (name === 'query_metrics')
      data = await engine.queryMetrics(args as { promql: string; time?: string });
    else if (name === 'search_logs')
      data = await engine.searchLogs(
        args as { query: string; start?: string; end?: string; limit?: number },
      );
    else if (name === 'get_service_health') data = await engine.getServiceHealth();
    else if (name === 'get_trace_by_correlation_id')
      data = await engine.getTraceByCorrelationId(
        args as { correlation_id: string; start?: string; end?: string },
      );
    else if (name === 'diagnose_incident')
      data = await engine.diagnoseIncident(
        args as { question: string; start?: string; end?: string },
      );
    else {
      return send({
        jsonrpc: '2.0',
        id: req.id,
        error: { code: -32601, message: `Unknown tool: ${name}` },
      });
    }
    return send({
      jsonrpc: '2.0',
      id: req.id,
      result: { content: [{ type: 'text', text: JSON.stringify(data, null, 2) }] },
    });
  }
  if (req.id !== undefined) {
    return send({
      jsonrpc: '2.0',
      id: req.id,
      error: { code: -32601, message: `Unsupported method: ${req.method}` },
    });
  }
}

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on('line', (line) => {
  if (!line.trim()) return;
  try {
    const parsed = JSON.parse(line) as {
      id?: unknown;
      method?: string;
      params?: Record<string, unknown>;
    };
    void handleRequest(parsed);
  } catch {
    // Ignore malformed stdin frames
  }
});

# Blinkut Flash Sale — AI Operations MCP Server

`services/ai-ops-mcp` provides an **evidence-first** operational copilot implementing the Model Context Protocol over **both**:
- **stdio JSON-RPC 2.0** (`node services/ai-ops-mcp/dist/mcp-stdio.js`)
- **HTTP** (`GET /tools`, `POST /tools/:name` on port `3006`)

Works completely **without** an external LLM API key.

## Exposed Tools
| Tool | Inputs | Data Source |
| --- | --- | --- |
| `query_metrics` | `{ promql, time? }` | Live Prometheus `/api/v1/query` |
| `search_logs` | `{ query, start?, end?, limit? }` | Live Loki `/loki/api/v1/query_range` |
| `get_service_health` | `{}` | Live `/health/ready` probes across services |
| `get_trace_by_correlation_id` | `{ correlation_id, start?, end? }` | Live Loki log timeline sorted chronologically |
| `diagnose_incident` | `{ question, start?, end? }` | Correlates all 8 signal families live |

## Anti-Fabrication Guarantee
- **Never** returns hardcoded root causes or fabricated metrics/logs.
- If Prometheus and Loki are unreachable or return zero matching data, `diagnose_incident` explicitly returns:
  `status: "insufficient_evidence"`, `likely_root_cause: null`, `confidence: 0`, and `uncertainty_notes`.

## Repeatable Incident Demonstration
Against a running Compose stack:
```bash
BASE_URL=http://localhost:3000 AI_OPS_URL=http://localhost:3006 \
  node scripts/simulate-incident.mjs "Why did checkout errors spike at 20:03?"
```

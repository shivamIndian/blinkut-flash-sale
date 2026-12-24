# Blinkut Flash Sale — Deployment Guide

## 1. Prerequisites
- Docker & Docker Compose v2
- Strong unique secrets generated for `JWT_SECRET`, `INTERNAL_SERVICE_TOKEN`, `PAYMENT_WEBHOOK_SECRET`, `GRAFANA_ADMIN_PASSWORD`, and all 5 database passwords.

## 2. Configuration
```bash
cp .env.example .env
```
Verify **production-critical flags**:
- `NODE_ENV=production`
- `EVAL_MODE_ENABLED=false` (unless explicitly deploying an isolated evaluation environment!)
- `ADMISSION_MODE=strict` (or `eval_bypass_waiting_room` only for direct automated evaluation suites)
- `PAYMENT_WEBHOOK_SECRET=<env-supplied-secret>` (evaluation test secret `whsec_aiopen_r2_test` supplied via env, never hardcoded)

## 3. Bring Up Stack
```bash
docker compose up -d postgres redis redpanda redpanda-init
```
Wait for healthy status:
```bash
docker compose ps
```

## 4. Run Database Migrations (All 5 Service Databases)
From a host or migration job with `*_DATABASE_URL` pointing to the PostgreSQL host:
```bash
pnpm install --frozen-lockfile
pnpm build
pnpm migrate:status
pnpm migrate:up
pnpm migrate:status
```

## 5. Start Services & Observability Stack
```bash
docker compose up -d --build
```
Exposed ports (local Compose):
- `3000`: API Gateway (`GET /health/live`, `GET /health/ready`)
- `3001`: Catalog Service
- `3002`: Inventory Service
- `3003`: Checkout Service
- `3004`: Payment Service
- `3005`: Notification Worker
- `3006`: AI Ops MCP Server (`GET /tools`, `POST /tools/:name`)
- `3007`: Grafana Dashboard (auto-provisioned)
- `9090`: Prometheus (+ Alert Rules)
- `3100`: Loki Log Aggregation
- `4317/4318`: OpenTelemetry Collector (gRPC/HTTP)
- `19092`: Redpanda Kafka External API

## 6. Post-Deployment Verification
```bash
for p in 3000 3001 3002 3003 3004 3005 3006; do
  echo "=== :$p ===" && curl -sf "http://localhost:$p/health/ready" && echo
done
curl -sf http://localhost:9090/-/healthy && echo "prometheus ok"
```

## 7. Production Scaling Notes
- Split logical DBs onto dedicated RDS/Cloud SQL instances per service by updating `*_DATABASE_URL`.
- Put PgBouncer in front of `inventory_db` and `checkout_db` for high connection fan-in.
- Run Redpanda/Kafka with `replicationFactor: 3` and `min.insync.replicas: 2`.
- Keep `/internal/*` and `/metrics` off the public load balancer.

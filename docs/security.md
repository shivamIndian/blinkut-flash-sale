# Blinkut Flash Sale — Security Architecture & Audit

## 1. Security Controls Matrix

| Area | Control Implemented | Location |
| --- | --- | --- |
| **Authentication** | HS256 JWT verification using Node `crypto.timingSafeEqual`; rejects `alg=none`, tampered signatures, and expired tokens | `packages/security/src/index.ts` |
| **Authorization** | Ownership checks enforced on reservations (`POST /api/checkout`) and orders (`GET /api/orders/:id`) using verified JWT `sub` | `checkout.saga.ts`, `checkout.controller.ts` |
| **Service-to-Service Auth** | Constant-time `X-Internal-Service-Token` verification on all `/internal/*` endpoints | `packages/security`, all service controllers |
| **Webhook Signature Verification** | Raw `Buffer` (`rawBody: true` in both `api-gateway` & `payment-service`), `t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw>")>`, constant-time `timingSafeEqual`, replay window (`WEBHOOK_REPLAY_WINDOW_SEC=300`), future skew cap (`60s`), `webhook_deliveries` unique dedup | `gateway.controller.ts`, `payment.controller.ts`, `packages/security` |
| **Secret Management** | Zero hardcoded production secrets; `PAYMENT_WEBHOOK_SECRET`, `JWT_SECRET`, `INTERNAL_SERVICE_TOKEN`, and all DB passwords validated fail-fast via Zod at boot; `.env` ignored by Git; `.env.example` contains placeholders only | `packages/config`, `.env.example`, `.gitignore` |
| **Rate Limiting & Spike Protection** | Atomic Redis Lua per-user rate limiter + concurrency admission leases + FIFO waiting room with bounded local fallback & `Retry-After` on all `429` responses | `services/api-gateway/src/traffic-control.ts` |
| **Input Validation** | Strict Zod schemas (`.strict()`, integer bounds `qty >= 1`, `qty <= MAX_RESERVATION_QTY`, UUID checks) + DB `CHECK` constraints | All controllers + SQL migrations |
| **SQL Injection Prevention** | 100% parameterized queries (`$1, $2, ...`) via `pg`; zero interpolated user input | All repositories |
| **Secure Headers & CORS** | `helmet()` middleware + explicit env-driven `CORS_ORIGINS` | `services/api-gateway/src/main.ts` |
| **Sensitive Logging Redaction** | Pino `redact` censors `authorization`, `x-signature`, `x-eval-secret`, `x-internal-service-token`, `cookie`, `password`, `secret`, `token` | `packages/observability/src/index.ts` |
| **Safe Error Responses** | Global exception filter returns structured `{ error: { code, message, correlation_id } }` without stack traces | `packages/observability/src/index.ts` |
| **Evaluation Endpoint Restriction** | `POST /api/eval/setup` fails closed (`EVAL_MODE_ENABLED` defaults to `false` → `404 Not Found`); supports optional `X-Eval-Secret` defense-in-depth | `packages/config`, `gateway.controller.ts` |
| **Container Least Privilege** | Multi-stage `node:22-alpine` images run as non-root `USER app`; PostgreSQL roles have cross-DB `CONNECT` revoked | `Dockerfile.service`, `00-init-databases.sh` |

## 2. Automated Static Audit
Run anytime via:
```bash
node scripts/security-audit.mjs
```
Checks: no JS `eval()` / `new Function()`, no hardcoded `whsec_aiopen_r2_test` in `src/`, no `JSON.stringify` HMAC anti-pattern, no non-parameterized SQL string interpolation, Helmet/CORS/`rawBody: true`/shutdown hooks, `timingSafeEqual`, fail-closed `EVAL_MODE_ENABLED=false`, and Pino redaction.

## 3. Production Hardening Checklist
- Rotate `JWT_SECRET`, `INTERNAL_SERVICE_TOKEN`, `PAYMENT_WEBHOOK_SECRET`, and all DB passwords before go-live.
- Ensure `EVAL_MODE_ENABLED=false` in production (alert/verify during deployment).
- Restrict `/metrics` and `/internal/*` ports to private VPC/mesh networking.
- Run behind TLS-terminating ingress/load balancer (Envoy/ALB/Nginx).

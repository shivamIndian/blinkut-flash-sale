# One-shot live Docker Compose + Redpanda + Redis + k6 + Observability + AI Ops verification.
# Run after starting Docker Desktop (whale icon -> "Engine running").
$ErrorActionPreference = 'Stop'

Write-Output "=== 0. Verify Docker Engine ==="
docker info --format '{{.ServerVersion}}'

if (-not (Test-Path ".env")) {
  Write-Output "Creating .env from .env.example (dev values only, git-ignored)..."
  $raw = Get-Content ".env.example" -Raw
  $raw = $raw -replace 'replace_with_32_byte_random_hex_dev_only', 'dev-jwt-secret-local-compose-1234567890'
  $raw = $raw -replace 'replace_with_internal_service_token_dev_only', 'dev-internal-token-local-compose-123456'
  $raw = $raw -replace 'replace_with_webhook_signing_secret', 'whsec_aiopen_r2_test'
  $raw = $raw -replace 'replace_with_postgres_admin_password', 'dev_pg_admin_pass'
  $raw = $raw -replace 'replace_with_inventory_db_password', 'dev_inv_pass'
  $raw = $raw -replace 'replace_with_catalog_db_password', 'dev_cat_pass'
  $raw = $raw -replace 'replace_with_checkout_db_password', 'dev_chk_pass'
  $raw = $raw -replace 'replace_with_payment_db_password', 'dev_pay_pass'
  $raw = $raw -replace 'replace_with_notification_db_password', 'dev_not_pass'
  $raw = $raw -replace '^EVAL_MODE_ENABLED=false$', 'EVAL_MODE_ENABLED=true'
  Set-Content ".env" $raw -NoNewline
}

Write-Output "=== 1. Boot Postgres, Redis, Redpanda ==="
docker compose up -d postgres redis redpanda redpanda-init
Start-Sleep -Seconds 8

Write-Output "=== 2. Run Migrations (all 5 DBs) ==="
$env:INVENTORY_DATABASE_URL = "postgresql://inventory_user:dev_inv_pass@localhost:5433/inventory_db"
$env:CATALOG_DATABASE_URL = "postgresql://catalog_user:dev_cat_pass@localhost:5433/catalog_db"
$env:CHECKOUT_DATABASE_URL = "postgresql://checkout_user:dev_chk_pass@localhost:5433/checkout_db"
$env:PAYMENT_DATABASE_URL = "postgresql://payment_user:dev_pay_pass@localhost:5433/payment_db"
$env:NOTIFICATION_DATABASE_URL = "postgresql://notification_user:dev_not_pass@localhost:5433/notification_db"
pnpm build
node scripts/migrate.mjs up
node scripts/migrate.mjs status

Write-Output "=== 3. Boot All 7 Services + Observability Stack ==="
docker compose up -d --build
Start-Sleep -Seconds 15

Write-Output "=== 4. Health & Readiness Checks (M1/M7) ==="
foreach ($port in 3000,3001,3002,3003,3004,3005,3006) {
  $resp = Invoke-RestMethod -Uri "http://localhost:$port/health/ready" -TimeoutSec 5
  Write-Output ":$port -> $($resp.status)"
}

Write-Output "=== 5. Live M4/M5 Smoke: Eval Setup -> Redpanda -> Catalog Sync -> Redis Cache ==="
$setup = Invoke-RestMethod -Method Post -Uri "http://localhost:3000/api/eval/setup" -ContentType "application/json" -Body '{"store_id":"store-1","product_id":"product-1","stock":20,"users":5}'
Start-Sleep -Seconds 3
$cat1 = Invoke-RestMethod -Uri "http://localhost:3000/api/stores/store-1/products"
$cat2 = Invoke-RestMethod -Uri "http://localhost:3000/api/stores/store-1/products"
Write-Output "Catalog 1 served_from=$($cat1.served_from) available=$($cat1.products[0].available_qty)"
Write-Output "Catalog 2 served_from=$($cat2.served_from) available=$($cat2.products[0].available_qty)"

Write-Output "=== 6. Live M6: grafana/k6 Load Test ==="
docker run --rm --network blinkut-flash-sale_blinkut `
  -v "${PWD}:/work" -w /work `
  -e BASE_URL=http://api-gateway:3000 `
  -e STOCK=100 -e USERS=200 -e VUS=40 -e DURATION=15s `
  grafana/k6 run tests/load/flash-sale.js

Write-Output "=== 7. Live G2: Catalog Rebuild Replay ==="
$env:KAFKA_BROKERS = "localhost:19092"
node scripts/replay-events.mjs --mode=catalog-rebuild

Write-Output "=== 8. Live M7: AI Ops Incident Demo ==="
$env:BASE_URL = "http://localhost:3000"
$env:AI_OPS_URL = "http://localhost:3006"
node scripts/simulate-incident.mjs "Why did checkout errors spike at 20:03?"

Write-Output "=== DONE — Open Grafana at http://localhost:3007 ==="
